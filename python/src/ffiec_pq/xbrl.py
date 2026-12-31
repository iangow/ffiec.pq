"""Process XBRL one filing at a time, preserving the original fact text."""

from datetime import date
from itertools import batched
from xml.etree import ElementTree as ET

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from ._files import archives, output_dir
from ._provenance import open_source
from .convert import staging

_SCHEMA = pa.schema(
    [
        ("IDRSSD", pa.int32()),
        ("date", pa.date32()),
        ("schedule", pa.string()),
        ("item", pa.string()),
        ("unitRef", pa.string()),
        ("decimals", pa.string()),
        ("value", pa.string()),
        ("n_attrs", pa.int32()),
    ]
)


def _facts(z, period, ns_prefix):
    found = set()
    for name in z.namelist():
        if not name.endswith(".xbrl.xml"):
            continue
        if name in found:
            raise ValueError(f"Duplicate XBRL member: {name}")
        found.add(name)
        with z.open(name) as stream:
            ns = None
            count = 0
            for event, node in ET.iterparse(
                stream, events=("start-ns", "end")
            ):
                if event == "start-ns":
                    if node[0] == ns_prefix:
                        ns = "{" + node[1] + "}"
                    continue
                if not ns or not node.tag.startswith(ns):
                    continue
                ref = node.get("contextRef", "")
                schedule, key, when = ref.split("_")
                if (
                    not schedule
                    or not key.isdigit()
                    or date.fromisoformat(when) != period
                ):
                    raise ValueError(f"Unexpected context {ref!r} in {name}")
                yield (
                    int(key),
                    period,
                    schedule,
                    node.tag[len(ns) :],
                    node.get("unitRef"),
                    node.get("decimals"),
                    "".join(node.itertext()),
                    len(node.attrib),
                )
                count += 1
                node.clear()
        if not count:
            raise ValueError(f"No {ns_prefix} facts found in {name}")
    if not found:
        raise ValueError(f"No XBRL filings found for {period}")


def ffiec_process_xbrls(
    zipfiles=None,
    *,
    raw_data_dir=None,
    data_dir=None,
    schema="ffiec",
    ns_prefix="cc",
    archive=False,
) -> pl.DataFrame:
    """Convert local XBRL ZIPs, optionally saving prior files in archive/."""
    files = archives(zipfiles, raw_data_dir, schema, "xbrl")
    root = output_dir(data_dir, schema)
    log = []
    for period, path in files:
        name = f"xbrl_{period:%Y%m%d}.parquet"
        with (
            staging(root, archive) as stage,
            open_source(path, period, "xbrl") as (z, meta),
            pq.ParquetWriter(
                stage / name,
                _SCHEMA.with_metadata(
                    meta
                    | {"ffiec_table": "xbrl", "ffiec_ns_prefix": ns_prefix}
                ),
                compression="zstd",
            ) as writer,
        ):
            for block in batched(_facts(z, period, ns_prefix), 65536):
                writer.write_table(
                    pa.Table.from_arrays(list(zip(*block)), schema=_SCHEMA)
                )
        log.append(
            {
                "zipfile": path.name,
                "date_raw": f"{period:%Y%m%d}",
                "date": period,
                "parquet": name,
            }
        )
    return pl.DataFrame(log)

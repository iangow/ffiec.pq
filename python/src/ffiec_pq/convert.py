"""Convert quarter ZIPs without expanding them or materializing a quarter."""

import json
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ._archive import install
from ._files import DATA, archives, members, output_dir, selection
from ._provenance import VERSION, open_source, utc_now
from ._read import TYPES, batches, header, kind, read_por


@contextmanager
def staging(root, archive):
    """Validate everything in a quarter before replacing any of its files."""
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root, prefix=".ffiec-") as temp:
        stage = Path(temp)
        yield stage
        paths = sorted(stage.glob("*.parquet"))
        for path in paths:
            pq.read_metadata(path)
        install(root, paths, archive=archive)


def _plan(z, groups):
    # Only items appearing in more than one member need cross-member state.
    mapping = defaultdict(list)
    counts = Counter()
    for schedule, names in groups.items():
        if schedule == "por":
            continue
        for name in names:
            with z.open(name) as stream:
                items = header(stream)[0][1:]
            counts.update(items)
            for item in items:
                if schedule not in mapping[item]:
                    mapping[item].append(schedule)
    return mapping, {item: {} for item, n in counts.items() if n > 1}


def _index(mapping, period):
    items = sorted(mapping)
    return pa.table(
        {
            "item": pa.array(items, pa.string()),
            "schedule": pa.array(
                [mapping[i] for i in items], pa.list_(pa.string())
            ),
            "date": pa.repeat(pa.scalar(period, pa.date32()), len(items)),
        }
    )


def _long_schema(dtype):
    return pa.schema(
        [
            ("IDRSSD", pa.int32()),
            ("date", pa.date32()),
            ("item", pa.string()),
            ("value", dtype),
        ]
    )


def _unique(ids, item, values, seen):
    # Sparse full join by bank. Identical facts collapse, conflicts are errors.
    keep = []
    for key, value in zip(ids.to_pylist(), values.to_pylist(), strict=True):
        if key in seen:
            if seen[key] != value:
                raise ValueError(
                    f"Conflicting values for {item}, IDRSSD {key}"
                )
            keep.append(False)
        else:
            seen[key] = value
            keep.append(True)
    mask = pa.array(keep, pa.bool_())
    return ids.filter(mask), values.filter(mask)


def _write_batch(columns, period, writers, shared):
    keys = columns.pop("IDRSSD")
    chunks = defaultdict(list)
    for item, values in columns.items():
        if values.null_count == len(values):
            continue
        ids = keys.filter(pc.is_valid(values))
        values = values.drop_null()
        if item in shared:
            ids, values = _unique(ids, item, values, shared[item])
        if len(ids):
            dtype = kind(item)
            chunks["float" if dtype == "pure" else dtype].append(
                (ids, pa.repeat(item, len(ids)), values)
            )
    for dtype, arrays in chunks.items():
        ids, items, values = map(pa.concat_arrays, zip(*arrays))
        dates = pa.repeat(pa.scalar(period, pa.date32()), len(ids))
        writers[dtype].write_table(
            pa.Table.from_arrays(
                [ids, dates, items, values], schema=_long_schema(TYPES[dtype])
            )
        )


def _quarter(path, period, stage, schedules):
    log = []
    suffix = f"{period:%Y%m%d}.parquet"
    with (
        open_source(path, period, "tsv", schedules) as (z, meta),
        ExitStack() as stack,
    ):
        groups = members(z, period, schedules)
        mapping, shared = _plan(z, groups)
        index = f"ffiec_schedules_{suffix}"
        if groups.keys() - {"por"}:
            schedule_index = _index(mapping, period).replace_schema_metadata(
                meta | {"ffiec_table": "ffiec_schedules"}
            )
            pq.write_table(schedule_index, stage / index)
            writers = {
                key: stack.enter_context(
                    pq.ParquetWriter(
                        stage / f"ffiec_{key}_{suffix}",
                        _long_schema(dtype).with_metadata(
                            meta | {"ffiec_table": f"ffiec_{key}"}
                        ),
                        compression="zstd",
                    )
                )
                for key, dtype in TYPES.items()
            }
        for key, names in groups.items():
            repairs = set()
            if key == "por":
                pq.write_table(
                    read_por(z, names[0], period).replace_schema_metadata(
                        meta | {"ffiec_table": "por"}
                    ),
                    stage / f"por_{suffix}",
                )
            else:
                for name in names:
                    for columns in batches(z, name, repairs):
                        _write_batch(columns, period, writers, shared)
            log.append(
                {
                    "type": "por" if key == "por" else "schedule",
                    "kind": key,
                    "date": period,
                    "parquet": f"por_{suffix}" if key == "por" else index,
                    "zipfile": path.name,
                    "n_parts": len(names),
                    "repairs": sorted(repairs, reverse=True),
                    "inner_files": [Path(n).name for n in names],
                    "ok": True,
                }
            )
    return log, meta


def ffiec_process(
    zipfiles=None,
    *,
    raw_data_dir=None,
    data_dir=None,
    schema="ffiec",
    schedules=None,
    create_item_pqs=True,
    keep_process_data=None,
    archive=False,
) -> pl.DataFrame:
    """Convert local All Schedules ZIPs and return one log row per schedule.

    Explicit ZIP paths need no raw directory. With no paths, discover all
    quarters and save the log. Subsets use a separate subdirectory, including
    when only one schedule is requested. Pass "por" to include the roster.
    Set archive=True to save replaced files in archive/ before installation.
    """
    files = archives(zipfiles, raw_data_dir, schema, "tsv")
    schedules = selection(schedules)
    root = output_dir(data_dir, schema, schedules)
    results = []
    sources = []
    for period, path in files:
        with staging(root, archive) as stage:
            entries, meta = _quarter(path, period, stage, schedules)
            results.extend(entries)
            sources.append(meta)
            if create_item_pqs:
                for name in (
                    "ffiec_items.parquet",
                    "ffiec_item_details.parquet",
                ):
                    if not (root / name).exists():
                        copyfile(DATA / name, stage / name)
    log = pl.DataFrame(
        results,
        schema_overrides={"repairs": pl.List(pl.String), "n_parts": pl.Int32},
    ).sort("date", "type", "kind")
    if keep_process_data is None:
        keep_process_data = zipfiles is None
    if keep_process_data:
        with staging(root, archive) as stage:
            log.write_parquet(
                stage / "ffiec_process_data.parquet",
                metadata={
                    "ffiec_table": "ffiec_process_data",
                    "ffiec_pq_version": VERSION,
                    "converted_at_utc": utc_now(),
                    "ffiec_sources": json.dumps(
                        sources, separators=(",", ":")
                    ),
                },
            )
    return log

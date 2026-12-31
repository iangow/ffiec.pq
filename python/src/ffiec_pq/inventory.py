"""Offline inventory of FFIEC ZIPs and quarterly Parquet footers."""

import re
from datetime import date
from pathlib import Path
from zipfile import BadZipFile
from zlib import error as ZlibError

import polars as pl

from ._files import (
    ffiec_list_zips,
    output_dir,
    quarter_end,
    selection,
    zip_date,
)
from ._provenance import (
    URL,
    ffiec_file_metadata,
    read_receipt,
    scope,
    sidecar,
    valid_date,
    valid_digest,
    valid_utc,
)
from ._read import TYPES
from .download import _validate

_CACHE = {
    "date": pl.Date,
    "format": pl.String,
    "file": pl.String,
    "zipfile": pl.String,
    "size_bytes": pl.Int64,
    "status": pl.String,
    "call_updated": pl.Date,
    "downloaded_at_utc": pl.String,
    "recorded_sha256": pl.String,
    "sha256": pl.String,
    "content_sha256": pl.String,
}
_PERIOD = {
    "date": pl.Date,
    "format": pl.String,
    "n_tables": pl.Int64,
    "complete": pl.Boolean,
    "missing_tables": pl.List(pl.String),
    "unreadable_tables": pl.List(pl.String),
    "provenance": pl.String,
    "file": pl.String,
    "sha256": pl.String,
    "content_sha256": pl.String,
    "call_updated": pl.Date,
    "downloaded_at_utc": pl.String,
    "converted_at_utc": pl.String,
    "ffiec_pq_version": pl.String,
}


def _cached_row(path, period, kind, verify):
    receipt = read_receipt(path)
    recorded = receipt.get("SHA256")
    size = path.stat().st_size
    digest = content = None
    if not size:
        status = "empty"
    elif not receipt:
        status = "invalid_receipt" if sidecar(path).exists() else "untracked"
    elif receipt["Size-Bytes"] != str(size):
        status = "mismatch"
    else:
        status = "recorded"
    if verify and size:
        try:
            digest, content = _validate(path, period, kind, checksum=True)
        except (
            OSError,
            BadZipFile,
            ValueError,
            RuntimeError,
            EOFError,
            ZlibError,
        ):
            status = "unreadable"
        else:
            if status == "recorded":
                matches = (
                    digest == recorded
                    and receipt.get("Content-SHA256", content) == content
                )
                status = "verified" if matches else "mismatch"
    return {
        "date": period,
        "format": kind,
        "file": path.name,
        "zipfile": str(path),
        "size_bytes": size,
        "status": status,
        "downloaded_at_utc": (
            receipt["Downloaded-At-UTC"]
            if status in ("recorded", "verified")
            else None
        ),
        "call_updated": (
            date.fromisoformat(receipt["Call-Updated"])
            if status in ("recorded", "verified") and "Call-Updated" in receipt
            else None
        ),
        "content_sha256": content,
        "recorded_sha256": recorded,
        "sha256": digest,
    }


def cached_ffiec(
    raw_data_dir=None, *, schema="ffiec", format="tsv", verify=False
) -> pl.DataFrame:
    """List local ZIPs, sizes and recorded downloads, excluding archives.

    By default only inspect names, sizes and receipts. With verify=True,
    also check member names and CRCs and compute the actual ZIP SHA-256.
    Valid manual ZIPs without a receipt stay untracked. Never modifies files.
    """
    files = ffiec_list_zips(raw_data_dir, schema, format)
    rows = [
        _cached_row(Path(name), period, format, verify)
        for name, period in files.iter_rows()
    ]
    return pl.DataFrame(rows, schema=_CACHE)


def _expected(kind, schedules, tables):
    if kind == "xbrl":
        if schedules:
            raise ValueError("Schedules apply only to TSV archives")
        expected = ["xbrl"]
    elif kind == "tsv":
        expected = []
        if schedules != ["por"]:
            expected = [f"ffiec_{t}" for t in TYPES] + ["ffiec_schedules"]
        if not schedules or "por" in schedules:
            expected.append("por")
    else:
        raise ValueError("Expected 'tsv' or 'xbrl'")
    if tables is None:
        return expected
    requested = [tables] if isinstance(tables, str) else list(tables)
    if not requested or set(requested) - set(expected):
        raise ValueError(f"Select one or more of: {', '.join(expected)}")
    return list(dict.fromkeys(requested))


def _provenance(metadata, period, kind, schedules):
    if not any(metadata.values()):
        return {"provenance": "unknown"}
    # A readable directory can contain different builds or legacy files.
    # Never attribute one file's provenance to the entire quarter.
    mixed = {"provenance": "inconsistent"}
    first = next(iter(metadata.values()))
    source = first.get("ffiec_source_file", "")
    try:
        source_date = zip_date(Path(source), kind)
    except ValueError:
        return mixed
    if (
        source_date != period
        or Path(source).name != source
        or first.get("ffiec_period") != period.isoformat()
        or first.get("ffiec_format") != kind
        or first.get("ffiec_schedules") != scope(schedules)
        or not valid_digest(first.get("ffiec_source_sha256", ""))
        or not re.fullmatch("[1-9][0-9]*", first.get("ffiec_source_bytes", ""))
        or not first.get("ffiec_pq_version")
        or not valid_utc(first.get("converted_at_utc", ""))
    ):
        return mixed
    if "ffiec_content_sha256" in first and not valid_digest(
        first["ffiec_content_sha256"]
    ):
        return mixed
    if "ffiec_call_updated" in first and not valid_date(
        first["ffiec_call_updated"]
    ):
        return mixed
    if kind == "tsv" and not valid_digest(
        first.get("ffiec_schema_sha256", "")
    ):
        return mixed
    if kind == "xbrl" and "ffiec_ns_prefix" not in first:
        return mixed
    if "downloaded_at_utc" in first or "ffiec_source_url" in first:
        if first.get("ffiec_source_url") != URL or not valid_utc(
            first.get("downloaded_at_utc", "")
        ):
            return mixed
    for name, fields in metadata.items():
        if fields != first | {"ffiec_table": name}:
            return mixed
    return {
        "provenance": "consistent",
        "file": source,
        "sha256": first["ffiec_source_sha256"],
        "content_sha256": first.get("ffiec_content_sha256"),
        "call_updated": (
            date.fromisoformat(first["ffiec_call_updated"])
            if "ffiec_call_updated" in first
            else None
        ),
        "downloaded_at_utc": first.get("downloaded_at_utc"),
        "converted_at_utc": first["converted_at_utc"],
        "ffiec_pq_version": first["ffiec_pq_version"],
    }


def _period_row(root, period, kind, schedules, tables):
    metadata = {}
    missing, unreadable = [], []
    for name in tables:
        path = root / f"{name}_{period:%Y%m%d}.parquet"
        try:
            metadata[name] = ffiec_file_metadata(path)
        except FileNotFoundError:
            missing.append(name)
        except (OSError, ValueError, NotImplementedError):
            unreadable.append(name)
    complete = not missing and not unreadable
    source = (
        _provenance(metadata, period, kind, schedules)
        if complete
        else {"provenance": "incomplete"}
    )
    return (
        dict.fromkeys(_PERIOD)
        | {
            "date": period,
            "format": kind,
            "n_tables": len(metadata),
            "complete": complete,
            "missing_tables": missing,
            "unreadable_tables": unreadable,
        }
        | source
    )


def local_ffiec_periods(
    data_dir=None, *, schema="ffiec", format="tsv", schedules=None, tables=None
) -> pl.DataFrame:
    """Inspect quarters with at least one requested file, in date order.

    Read only Parquet footers. Schedules select a separate subset directory.
    Tables narrow the expected outputs within that directory. A complete set
    of readable files can still have unknown or inconsistent provenance.
    """
    schedules = selection(schedules)
    tables = _expected(format, schedules, tables)
    root = output_dir(data_dir, schema, schedules)
    dates = set()
    for path in root.glob("*.parquet"):
        name, _, token = path.stem.rpartition("_")
        if name in tables and len(token) == 8 and token.isdigit():
            try:
                dates.add(quarter_end(token))
            except ValueError:
                continue
    rows = [
        _period_row(root, period, format, schedules, tables)
        for period in sorted(dates)
    ]
    return pl.DataFrame(rows, schema=_PERIOD)


def check_ffiec(
    period: str | date,
    *,
    data_dir=None,
    schema="ffiec",
    format="tsv",
    schedules=None,
    tables=None,
) -> dict:
    """Check one quarter locally, including a wholly absent quarter."""
    schedules = selection(schedules)
    tables = _expected(format, schedules, tables)
    root = output_dir(data_dir, schema, schedules)
    return _period_row(root, quarter_end(period), format, schedules, tables)

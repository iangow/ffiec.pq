"""Incremental, quarter-at-a-time updates of local Call Report data."""

import sys
from datetime import date
from pathlib import Path
from time import sleep

import polars as pl

from ._files import (
    PRODUCTS,
    directory,
    ffiec_data_dir,
    ffiec_list_zips,
    ffiec_raw_data_dir,
    filename,
    quarter_end,
    selection,
)
from ._provenance import read_receipt, sha256
from .convert import ffiec_process
from .download import available_ffiec, download_ffiec_file
from .inventory import _cached_row, check_ffiec
from .xbrl import ffiec_process_xbrls

_RESULT = {
    "date": pl.Date,
    "format": pl.String,
    "call_updated": pl.Date,
    "reason": pl.String,
    "download": pl.Boolean,
    "rebuild": pl.Boolean,
}


def _periods(periods):
    if periods is None:
        return None
    if isinstance(periods, (str, date)):
        periods = [periods]
    requested = {quarter_end(period) for period in periods}
    if not requested:
        raise ValueError("Supply one or more quarter ends")
    return requested


def _listing(cache, requested, refresh, offline):
    if offline:
        dates = sorted(cache, reverse=True)
        if not dates:
            raise FileNotFoundError("No cached FFIEC ZIP files found")
        release = None
        recent = set()
    else:
        listing = available_ffiec()
        dates = listing["date"].to_list()
        release = listing["call_updated"][0]
        # Apply the rolling window to the whole listing before filtering.
        recent = set(dates if refresh == "all" else dates[:refresh])
    if requested is not None:
        absent = requested.difference(dates)
        if absent:
            missing = ", ".join(map(str, sorted(absent)))
            source = "the cache" if offline else "FFIEC"
            raise ValueError(
                f"Quarter(s) unavailable from {source}: {missing}"
            )
        dates = [d for d in dates if d in requested]
    return dates, recent, release


def _cached_source(path, period, kind, refresh, release, offline):
    """Return a reason to download or the verified local source identity."""
    if path is None:
        return "missing_zip", None
    receipt = read_receipt(path)
    if refresh:
        stamp = receipt.get("Call-Updated")
        if not stamp or not release or date.fromisoformat(stamp) < release:
            return "refresh", None

    # Matching the hash of a previously validated ZIP avoids decompressing
    # every member on each run. Do not trust the receipt on size alone.
    if receipt and receipt["Size-Bytes"] == str(path.stat().st_size):
        if sha256(path) == receipt["SHA256"]:
            return None, (receipt["SHA256"], receipt.get("Content-SHA256"))
    if refresh:
        return "invalid_zip", None

    # A manual ZIP can fill an older gap or support an offline conversion.
    row = _cached_row(path, period, kind, verify=True)
    if row["sha256"] is None:
        if offline:
            raise ValueError(f"Cannot use cached ZIP offline: {path}")
        return "invalid_zip", None
    return None, (row["sha256"], row["content_sha256"])


def _build_reason(report, force_rebuild, refresh):
    if force_rebuild:
        return "force_rebuild"
    if not report["complete"]:
        if not report["n_tables"] and not report["unreadable_tables"]:
            return "missing"
        return "incomplete"
    if report["provenance"] == "inconsistent":
        return "inconsistent"
    if refresh and report["provenance"] == "unknown":
        return "unknown_provenance"
    return None


def _matches(report, source):
    digest, content = source
    return report["sha256"] == digest or (
        content is not None and report["content_sha256"] == content
    )


def update_ffiec(
    data_dir=None,
    *,
    raw_data_dir=None,
    schema="ffiec",
    format="tsv",
    schedules=None,
    periods=None,
    refresh: int | str = 24,
    archive=True,
    dry_run=False,
    force_download=False,
    force_rebuild=False,
    offline=False,
    quiet=True,
) -> pl.DataFrame:
    """Fill gaps and check recent Call Report ZIPs for revisions.

    By default, check the latest 24 listed quarters when the shared Call
    Updated date advances. Use refresh="all" for all quarters or 0 for gaps
    and repairs only. Limit work to specific quarter ends with periods.
    An absent publication date triggers a fresh download in the window.

    Archive replaced files by default. Force a download independently of
    rebuilding Parquet. For a local rebuild without contacting FFIEC use
    offline=True, force_rebuild=True. Offline discovery uses cached ZIPs.

    Return one row per quarter requiring work, newest first. A dry run
    reads the listing and local files without fetching ZIPs or writing
    anything. A null rebuild decision awaits comparison of downloaded data.
    """
    if format not in PRODUCTS:
        raise ValueError("Expected 'tsv' or 'xbrl'")
    if refresh != "all" and (type(refresh) is not int or refresh < 0):
        raise ValueError("refresh must be a nonnegative integer or 'all'")
    if offline and force_download:
        raise ValueError("Cannot force a download offline")
    schedules = selection(schedules)
    if schedules and format == "xbrl":
        raise ValueError("Schedules apply only to TSV archives")
    requested = _periods(periods)
    raw = directory(ffiec_raw_data_dir(raw_data_dir), schema)
    outputs = dict(data_dir=ffiec_data_dir(data_dir), schema=schema)
    cache = {}
    for name, period in ffiec_list_zips(raw, None, format).iter_rows():
        if requested is not None and period not in requested:
            continue
        if period in cache:
            raise ValueError(f"Multiple {format} archives for {period}")
        cache[period] = Path(name)
    dates, recent, release = _listing(cache, requested, refresh, offline)
    rows = []
    downloaded = False
    for period in dates:
        report = check_ffiec(
            period, **outputs, format=format, schedules=schedules
        )
        refresh_zip = force_download or period in recent
        build = _build_reason(report, force_rebuild, refresh_zip)
        if not build and not refresh_zip:
            if not offline or report["provenance"] == "unknown":
                continue

        path = cache.get(period)
        if force_download:
            fetch, source = "force_download", None
        else:
            fetch, source = _cached_source(
                path, period, format, refresh_zip, release, offline
            )
        if fetch:
            target = raw / filename(period, format)
            if path is not None and path != target and not target.exists():
                raise ValueError(
                    f"Rename {path} to {target.name} before refresh"
                )
            if not dry_run:
                if downloaded:
                    sleep(1)
                if not quiet:
                    print(f"Downloading {format} {period}", file=sys.stderr)
                path = download_ffiec_file(
                    period,
                    raw_data_dir=raw,
                    schema=None,
                    format=format,
                    force=True,
                    archive=archive,
                )
                downloaded = True
                receipt = read_receipt(path)
                if not receipt:
                    raise OSError(f"Missing download receipt for {path}")
                source = receipt["SHA256"], receipt.get("Content-SHA256")

        if build:
            rebuild = True
        elif source is None:
            rebuild = None
        else:
            rebuild = not _matches(report, source)
        if not fetch and not rebuild:
            continue
        if rebuild and not dry_run:
            if not quiet:
                print(f"Converting {format} {period}", file=sys.stderr)
            if format == "tsv":
                ffiec_process(
                    path, **outputs, schedules=schedules, archive=archive
                )
            else:
                ffiec_process_xbrls(path, **outputs, archive=archive)
        rows.append(
            {
                "date": period,
                "format": format,
                "call_updated": release,
                "reason": build or fetch or "source_changed",
                "download": bool(fetch),
                "rebuild": rebuild,
            }
        )
    return pl.DataFrame(rows, schema=_RESULT)

"""Local repository layout and archive names shared with ffiec.pq."""

import os
import re
from collections.abc import Iterable
from datetime import date, datetime
from pathlib import Path
from zipfile import ZipFile

import polars as pl

PathLike = str | Path
DATA = Path(__file__).with_name("data")
PRODUCTS = {"tsv": "All Schedules", "xbrl": "XBRL"}
MEMBER = re.compile(
    r"FFIEC CDR Call (?:Schedule ([A-Za-z0-9]+)|Bulk POR) (\d{8})"
    r"(?:\s*\((\d+) of (\d+)\))?\.txt",
    re.I,
)


def _root(path, variable):
    if path is None:
        path = os.getenv(variable)
    if not path:
        raise ValueError(f"Provide {variable.lower()} or set {variable}.")
    return Path(path).expanduser().resolve()


def ffiec_data_dir(data_dir: PathLike | None = None) -> Path:
    """Return the configured Parquet parent directory."""
    return _root(data_dir, "DATA_DIR")


def ffiec_raw_data_dir(raw_data_dir: PathLike | None = None) -> Path:
    """Return the configured ZIP parent directory."""
    return _root(raw_data_dir, "RAW_DATA_DIR")


def directory(root, schema):
    return root / schema if schema else root


def selection(schedules):
    if schedules is None:
        return None
    if isinstance(schedules, str):
        schedules = [schedules]
    names = sorted({s.lower() for s in schedules})
    if not names or any(not re.fullmatch("[a-z0-9]+", s) for s in names):
        raise ValueError("Supply one or more schedule names, e.g. RC or POR")
    return names


def output_dir(data_dir, schema, schedules=None):
    root = directory(ffiec_data_dir(data_dir), schema)
    if schedules is not None:
        return root / "subsets" / "+".join(selection(schedules))
    return root


def quarter_end(period: str | date) -> date:
    if isinstance(period, str):
        period = date.fromisoformat(period)
    if isinstance(period, datetime):
        period = period.date()
    if not isinstance(period, date) or (period.month, period.day) not in {
        (3, 31),
        (6, 30),
        (9, 30),
        (12, 31),
    }:
        raise ValueError(f"Expected a quarter end, got {period}")
    return period


def filename(period: date, kind: str) -> str:
    return f"FFIEC CDR Call Bulk {PRODUCTS[kind]} {period:%m%d%Y}.zip"


def zip_date(path: Path, kind: str) -> date:
    if kind not in PRODUCTS:
        raise ValueError("Expected 'tsv' or 'xbrl'")
    pattern = rf"FFIEC CDR Call Bulk {PRODUCTS[kind]} (\d{{8}})\.zip"
    match = re.fullmatch(pattern, path.name, re.I)
    if not match:
        raise ValueError(f"Unexpected FFIEC {kind} archive name: {path.name}")
    return quarter_end(datetime.strptime(match[1], "%m%d%Y"))


def ffiec_list_zips(
    raw_data_dir: PathLike | None = None, schema="ffiec", type="tsv"
) -> pl.DataFrame:
    """List dated local bulk ZIPs, ordered by reporting date."""
    root = directory(ffiec_raw_data_dir(raw_data_dir), schema)
    if type not in PRODUCTS:
        raise ValueError("Expected 'tsv' or 'xbrl'")
    rows = []
    for path in root.glob("*.zip", case_sensitive=False):
        if path.is_file():
            try:
                rows.append((str(path), zip_date(path, type)))
            except ValueError:
                continue
    return pl.DataFrame(
        rows, schema={"zipfile": pl.String, "date": pl.Date}, orient="row"
    ).sort("date", "zipfile")


def archives(zipfiles, raw_data_dir, schema, kind):
    if zipfiles is None:
        zipfiles = ffiec_list_zips(raw_data_dir, schema, kind)["zipfile"]
    elif isinstance(zipfiles, (str, Path)):
        zipfiles = [zipfiles]
    paths = {}
    for name in zipfiles:
        path = Path(name).expanduser().resolve(strict=True)
        period = zip_date(path, kind)
        if period in paths:
            raise ValueError(f"Multiple {kind} archives for {period}")
        paths[period] = path
    for period, path in paths.items():
        if not path.is_file() or not path.stat().st_size:
            raise ValueError(f"Missing or empty {period} ZIP: {path}")
    if not paths:
        raise FileNotFoundError(f"No FFIEC bulk {kind} ZIP files found")
    return sorted(paths.items())


def members(z: ZipFile, period: date, schedules=None) -> dict[str, list[str]]:
    """Validate dates and part numbers before opening any selected data."""
    groups = {}
    for name in z.namelist():
        base = Path(name).name
        if name.endswith("/") or base.lower() == "readme.txt":
            continue
        m = MEMBER.fullmatch(base)
        if not m or m[2] != period.strftime("%m%d%Y"):
            raise ValueError(f"Unexpected member for {period}: {name}")
        key = (m[1] or "por").lower()
        groups.setdefault(key, []).append(
            (int(m[3] or 1), int(m[4] or 1), name)
        )
    if schedules is None:
        if "por" not in groups or len(groups) < 2:
            raise ValueError(f"Expected POR and schedules for {period}")
        schedules = sorted(groups)
    result = {}
    for key in schedules:
        if key not in groups:
            raise ValueError(f"Missing schedule {key} for {period}")
        parts = sorted(groups[key])
        if (key == "por" and len(parts) != 1) or any(
            (i, total) != (pos, len(parts))
            for pos, (i, total, _) in enumerate(parts, start=1)
        ):
            raise ValueError(f"Invalid multipart schedule {key} for {period}")
        result[key] = [name for _, _, name in parts]
    return result


def ffiec_list_pqs(
    data_dir: PathLike | None = None,
    schema="ffiec",
    all_files=False,
    *,
    schedules: str | Iterable[str] | None = None,
) -> pl.DataFrame:
    """List dated tables, optionally including metadata and processing logs."""
    root = output_dir(data_dir, schema, schedules)
    rows = []
    for path in sorted(root.glob("*.parquet")):
        name = re.sub(r"_\d{8}$", "", path.stem)
        if path.is_file() and (all_files or name != path.stem):
            rows.append((path.name, str(path), name))
    return pl.DataFrame(
        rows,
        schema=dict.fromkeys(
            ["base_name", "full_name", "schedule"], pl.String
        ),
        orient="row",
    )

"""Optional full-archive downloads via the FFIEC bulk data form."""

import hashlib
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

import polars as pl

from ._archive import install
from ._files import (
    PRODUCTS,
    directory,
    ffiec_raw_data_dir,
    filename,
    members,
    quarter_end,
)
from ._provenance import write_receipt


@contextmanager
def _collector(folder):
    try:
        import ffiec_data_collector as fdc
    except ImportError as exc:
        raise ImportError(
            "Install ffiec-pq[download] to access FFIEC"
        ) from exc

    client = fdc.FFIECDownloader(download_dir=folder)
    try:
        yield client, fdc
    finally:
        client.session.close()


def available_ffiec() -> pl.DataFrame:
    """List single-period Call Report dates on the FFIEC site, newest first."""
    with TemporaryDirectory() as tmp, _collector(Path(tmp)) as (client, fdc):
        periods = client.select_product(fdc.Product.CALL_SINGLE)
        dates = [p.date.date() for p in periods]
    if not dates:
        raise ValueError("No FFIEC Call Report dates returned")
    return pl.DataFrame({"date": dates}).sort("date", descending=True)


def _validate(path, period, kind, *, checksum=False):
    """Validate and optionally hash the same open ZIP."""
    with path.open("rb") as stream, ZipFile(stream) as z:
        if kind == "tsv":
            members(z, period)
        else:
            filings = [n for n in z.namelist() if n.endswith(".xbrl.xml")]
            if not filings or any(
                not n.endswith(f" {period:%m%d%Y}.xbrl.xml") for n in filings
            ):
                raise ValueError(f"Expected XBRL filings for {period}")
        bad = z.testzip()
        if bad:
            raise BadZipFile(f"CRC failure for {bad}")
        if checksum:
            stream.seek(0)
            return hashlib.file_digest(stream, "sha256").hexdigest()


def download_ffiec_file(
    period: str | date,
    *,
    raw_data_dir=None,
    schema="ffiec",
    format="tsv",
    force=False,
    archive=False,
) -> Path:
    """Fetch a quarter by end date (YYYYMMDD or ISO) or reuse a valid ZIP.

    A cache hit works offline. Pass force=True to refresh. An invalid cached
    file raises an error without replacing it. With archive=True, preserve
    replaced ZIPs and their download receipts in the cache's archive folder.
    """
    period = quarter_end(period)
    if format not in PRODUCTS:
        raise ValueError("Expected 'tsv' or 'xbrl'")
    root = directory(ffiec_raw_data_dir(raw_data_dir), schema)
    path = root / filename(period, format)
    if path.exists() and not force:
        _validate(path, period, format)
        return path

    root.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(dir=root) as tmp,
        _collector(Path(tmp)) as (client, fdc),
    ):
        # Never let the HTTP attachment filename choose a local path.
        response = client.download(
            product=fdc.Product.CALL_SINGLE,
            period=f"{period:%Y%m%d}",
            format=fdc.FileFormat[format.upper()],
            save_to_disk=False,
        )
        if not hasattr(response, "read"):
            raise OSError(response.error_message or "FFIEC download failed")
        staged = Path(tmp) / path.name
        with response, staged.open("wb") as dest:
            copyfileobj(response, dest)
        digest = _validate(staged, period, format, checksum=True)
        receipt = write_receipt(staged, digest)
        install(root, [staged, receipt], archive=archive, zip_digest=digest)
    return path

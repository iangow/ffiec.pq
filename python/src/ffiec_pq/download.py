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


def _call_updated(client):
    # The collector returns only bytes for in-memory downloads. Its current
    # implementation keeps the form's product-wide date on the client.
    stamp = getattr(client, "_call_updated", None)
    return stamp if type(stamp) is date else None


def available_ffiec() -> pl.DataFrame:
    """List quarter ends and the shared Call Updated date, newest first."""
    with TemporaryDirectory() as tmp, _collector(Path(tmp)) as (client, fdc):
        periods = client.select_product(fdc.Product.CALL_SINGLE)
        dates = [quarter_end(p.date) for p in periods]
        updated = _call_updated(client)
    if not dates:
        raise ValueError("No FFIEC Call Report dates returned")
    return (
        pl.DataFrame({"date": dates})
        .unique()
        .sort("date", descending=True)
        .with_columns(call_updated=pl.lit(updated, dtype=pl.Date))
    )


def _content_digest(z, kind):
    """Read all members for CRC checks and hash the named data streams.

    Sorting names and hashing uncompressed bytes ignores ZIP timestamps,
    compression and container order. Each digest has a fixed length.
    """
    content = hashlib.sha256()
    for info in sorted(z.infolist(), key=lambda entry: entry.filename):
        if info.is_dir():
            continue
        with z.open(info) as member:
            digest = hashlib.file_digest(member, "sha256").digest()
        name = info.filename
        if kind == "tsv" and Path(name).name.lower() == "readme.txt":
            continue
        if kind == "xbrl" and not name.endswith(".xbrl.xml"):
            continue
        content.update(hashlib.sha256(name.encode()).digest())
        content.update(digest)
    return content.hexdigest()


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
        if checksum:
            content = _content_digest(z, kind)
            stream.seek(0)
            return hashlib.file_digest(stream, "sha256").hexdigest(), content
        bad = z.testzip()
        if bad:
            raise BadZipFile(f"CRC failure for {bad}")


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
        digest, content = _validate(staged, period, format, checksum=True)
        receipt = write_receipt(staged, digest, content, _call_updated(client))
        install(root, [staged, receipt], archive=archive, zip_digest=digest)
    return path

"""ZIP download receipts and source identity for quarterly Parquet files."""

import hashlib
import os
import re
from contextlib import contextmanager
from datetime import UTC, date, datetime
from functools import cache
from importlib.metadata import version
from pathlib import Path
from zipfile import ZipFile

import pyarrow.parquet as pq

from ._files import DATA

URL = "https://cdr.ffiec.gov/public/pws/downloadbulkdata.aspx"
VERSION = version("ffiec-pq")


def utc_now():
    return (
        datetime.now(UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@cache
def _schema_hash():
    return sha256(DATA / "ffiec_schema.parquet")


def sidecar(path):
    return path.with_name(path.name + ".dcf")


def write_receipt(path, digest, content, call_updated):
    """Write a single DCF record next to a validated, staged download."""
    receipt = sidecar(path)
    release = f"Call-Updated: {call_updated}\n" if call_updated else ""
    receipt.write_text(
        f"URL: {URL}\n"
        f"File: {path.name}\n"
        f"Size-Bytes: {path.stat().st_size}\n"
        f"SHA256: {digest}\n"
        f"Content-SHA256: {content}\n"
        f"Downloaded-At-UTC: {utc_now()}\n"
        f"{release}",
        encoding="utf-8",
    )
    return receipt


def valid_utc(stamp):
    try:
        return (
            stamp.endswith("Z")
            and datetime.fromisoformat(stamp).tzinfo is not None
        )
    except ValueError:
        return False


def valid_digest(value):
    return re.fullmatch("[a-f0-9]{64}", value) is not None


def valid_date(value):
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def read_receipt(path):
    """Return recorded fields only for a well-formed receipt for this ZIP."""
    try:
        fields = {}
        for line in sidecar(path).read_text(encoding="utf-8").splitlines():
            key, sep, value = line.partition(":")
            if not key or not sep or key in fields:
                return {}
            fields[key] = value.strip()
        stamp = fields["Downloaded-At-UTC"]
        if (
            fields["URL"] != URL
            or fields["File"] != path.name
            or not valid_digest(fields["SHA256"])
            or not re.fullmatch("[1-9][0-9]*", fields["Size-Bytes"])
            or not valid_utc(stamp)
            or (
                "Call-Updated" in fields
                and not valid_date(fields["Call-Updated"])
            )
            or (
                "Content-SHA256" in fields
                and not valid_digest(fields["Content-SHA256"])
            )
        ):
            return {}
        return fields
    except (OSError, ValueError, KeyError):
        return {}


def scope(schedules):
    return ",".join(schedules) if schedules else "*"


@contextmanager
def open_source(path, period, kind, schedules=None):
    """Hash and parse the same open file, even if its pathname is replaced."""
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        meta = {
            "ffiec_source_file": path.name,
            "ffiec_source_sha256": digest,
            "ffiec_source_bytes": str(before.st_size),
            "ffiec_format": kind,
            "ffiec_period": period.isoformat(),
            "ffiec_schedules": scope(schedules),
            "ffiec_pq_version": VERSION,
            "converted_at_utc": utc_now(),
        }
        if kind == "tsv":
            meta["ffiec_schema_sha256"] = _schema_hash()
        fields = read_receipt(path)
        if fields.get("SHA256") == digest and fields["Size-Bytes"] == str(
            before.st_size
        ):
            meta["ffiec_source_url"] = fields["URL"]
            meta["downloaded_at_utc"] = fields["Downloaded-At-UTC"]
            if "Call-Updated" in fields:
                meta["ffiec_call_updated"] = fields["Call-Updated"]
            if "Content-SHA256" in fields:
                meta["ffiec_content_sha256"] = fields["Content-SHA256"]
        with ZipFile(stream) as z:
            yield z, meta
        after = os.fstat(stream.fileno())
        if (before.st_size, before.st_mtime_ns) != (
            after.st_size,
            after.st_mtime_ns,
        ):
            raise OSError(f"ZIP changed during conversion: {path}")


def ffiec_file_metadata(path: str | Path) -> dict[str, str]:
    """Read FFIEC provenance from a Parquet footer, or {} for older files."""
    fields = pq.read_metadata(Path(path).expanduser()).metadata or {}
    return {
        k.decode(): v.decode()
        for k, v in fields.items()
        if k.startswith(b"ffiec_")
        or k in (b"downloaded_at_utc", b"converted_at_utc")
    }

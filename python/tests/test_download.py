"""No external requests or real cache access."""

import sys
from datetime import date, datetime
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock
from zipfile import BadZipFile

import pytest

import ffiec_pq as fp


@pytest.fixture
def collector(monkeypatch):
    client = Mock()
    fake = SimpleNamespace(
        FFIECDownloader=lambda download_dir: client,
        Product=SimpleNamespace(CALL_SINGLE="single"),
        FileFormat={"TSV": "tsv", "XBRL": "xbrl"},
    )
    monkeypatch.setitem(sys.modules, "ffiec_data_collector", fake)
    return client


def test_available(collector):
    collector.select_product.return_value = [
        SimpleNamespace(date=datetime(2023, 12, 31)),
        SimpleNamespace(date=datetime(2024, 3, 31)),
    ]
    assert fp.available_ffiec()["date"].to_list() == [
        date(2024, 3, 31),
        date(2023, 12, 31),
    ]
    collector.session.close.assert_called_once()


def test_download_and_reuse(tmp_path, archive, collector):
    content = archive().read_bytes()
    collector.download.return_value = BytesIO(content)
    path = fp.download_ffiec_file("2024-03-31", raw_data_dir=tmp_path)
    assert path.read_bytes() == content
    assert path.name == "FFIEC CDR Call Bulk All Schedules 03312024.zip"
    assert path == fp.download_ffiec_file("20240331", raw_data_dir=tmp_path)
    collector.download.assert_called_once_with(
        product="single", period="20240331", format="tsv", save_to_disk=False
    )
    collector.session.close.assert_called_once()


@pytest.mark.parametrize("bad", ["html", "date", "failure", "interrupted"])
def test_failed_refresh_preserves_zip(tmp_path, archive, collector, bad):
    path = archive()
    before = path.read_bytes()
    if bad == "html":
        collector.download.return_value = BytesIO(b"<html></html>")
    if bad == "date":
        collector.download.return_value = BytesIO(
            before.replace(b"03312024", b"06302024")
        )
    if bad == "failure":
        collector.download.return_value = SimpleNamespace(error_message="no")
    if bad == "interrupted":
        collector.download.side_effect = OSError("connection lost")
    with pytest.raises((BadZipFile, ValueError, OSError)):
        fp.download_ffiec_file(
            "20240331", raw_data_dir=tmp_path / "raw", force=True
        )
    assert path.read_bytes() == before
    assert list(path.parent.iterdir()) == [path]
    collector.session.close.assert_called_once()


def test_bad_date(tmp_path, collector):
    with pytest.raises(ValueError, match="quarter end"):
        fp.download_ffiec_file("20240131", raw_data_dir=tmp_path)
    collector.download.assert_not_called()

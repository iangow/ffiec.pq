"""Repository inspection, including old files and partial repositories."""

import hashlib
import json
from datetime import date
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import polars as pl
import pyarrow.parquet as pq
import pytest

import ffiec_pq as fp
from ffiec_pq._cli import main

PERIOD = "2024-03-31"


def test_empty_and_absent(tmp_path):
    root = tmp_path / "missing"
    assert fp.cached_ffiec(root).is_empty()
    assert fp.local_ffiec_periods(root).is_empty()
    report = fp.check_ffiec(PERIOD, data_dir=root)
    assert not report["complete"]
    assert report["n_tables"] == 0
    assert len(report["missing_tables"]) == 7
    assert report["provenance"] == "incomplete"
    assert not root.exists()
    with pytest.raises(ValueError, match="quarter end"):
        fp.check_ffiec("2024-03-30", data_dir=root)
    with pytest.raises(ValueError, match="Select"):
        fp.check_ffiec(PERIOD, data_dir=root, tables="xbrl")
    with pytest.raises(ValueError, match="TSV"):
        fp.local_ffiec_periods(root, format="xbrl", schedules="RC")


def test_legacy_and_damaged_footers(tmp_path, monkeypatch):
    root = tmp_path / "ffiec"
    root.mkdir()
    # Legacy singular schedule maps, other formats and backups stay out.
    for name in [
        "por_20240331",
        "ffiec_schedule_20231231",
        "ffiec_items",
        "por_20230405",
        "xbrl_20240630",
        "por_20231231.parquet.part",
    ]:
        pl.DataFrame({"x": [1]}).write_parquet(root / f"{name}.parquet")
    (root / "ffiec_str_20240331.parquet").write_bytes(b"bad")
    (root / "archive").mkdir()
    (root / "archive/por_20231231.parquet").touch()

    def fail(*args, **kwargs):
        pytest.fail("inventory must only read footers")

    monkeypatch.setattr(pq, "read_table", fail)
    monkeypatch.setattr(pl, "read_parquet", fail)
    periods = fp.local_ffiec_periods(tmp_path)
    assert periods.height == 1
    row = periods.row(0, named=True)
    assert row == fp.check_ffiec(PERIOD, data_dir=tmp_path)
    assert row["date"] == date(2024, 3, 31)
    assert row["n_tables"] == 1
    assert row["unreadable_tables"] == ["ffiec_str"]
    assert len(row["missing_tables"]) == 5
    assert not row["complete"] and row["file"] is None
    por = fp.check_ffiec("20240331", data_dir=tmp_path, tables="por")
    assert por["complete"] and por["provenance"] == "unknown"
    assert por["sha256"] is None
    assert fp.ffiec_file_metadata(root / "por_20240331.parquet") == {}
    assert fp.local_ffiec_periods(tmp_path, format="xbrl").height == 1


def test_download_to_parquet(archive, tmp_path, collector, monkeypatch):
    payload = archive().read_bytes()
    expected = hashlib.sha256(payload).hexdigest()
    collector.download.return_value = BytesIO(payload)
    path = fp.download_ffiec_file(PERIOD, raw_data_dir=tmp_path)
    with monkeypatch.context() as m:

        def no_zip_reads(*args):
            pytest.fail("default cache inventory opened ZIP")

        m.setattr(ZipFile, "__init__", no_zip_reads)
        row = fp.cached_ffiec(tmp_path).row(0, named=True)
    assert row["status"] == "recorded"
    assert row["sha256"] is None
    assert row["recorded_sha256"] == expected
    assert row["size_bytes"] == len(payload)
    verified = fp.cached_ffiec(tmp_path, verify=True).row(0, named=True)
    assert verified["status"] == "verified"
    assert verified["sha256"] == expected
    fp.ffiec_process(path, data_dir=tmp_path, keep_process_data=True)
    report = fp.check_ffiec(PERIOD, data_dir=tmp_path)
    assert report == fp.local_ffiec_periods(tmp_path).row(0, named=True)
    assert report["provenance"] == "consistent"
    assert report["complete"] and report["n_tables"] == 7
    assert report["sha256"] == expected
    assert report["downloaded_at_utc"] == row["downloaded_at_utc"]
    assert report["converted_at_utc"] >= row["downloaded_at_utc"]
    assert report["ffiec_pq_version"]
    for name in fp.ffiec_list_pqs(tmp_path)["full_name"]:
        fields = fp.ffiec_file_metadata(name)
        assert fields["ffiec_source_sha256"] == expected
        assert fields["ffiec_source_file"] == path.name
        assert fields["ffiec_period"] == PERIOD
        assert fields["ffiec_table"] == Path(name).stem[:-9]
        assert fields["ffiec_schedules"] == "*"
        assert fields["ffiec_source_bytes"] == str(len(payload))
        assert fields["ffiec_schema_sha256"]
        assert str(tmp_path) not in str(fields)
    meta = fp.ffiec_file_metadata(
        tmp_path / "ffiec/ffiec_process_data.parquet"
    )
    assert (
        json.loads(meta["ffiec_sources"])[0]["ffiec_source_sha256"] == expected
    )
    collector.download.assert_called_once()


def test_untracked_and_damaged_cache(archive, tmp_path):
    path = archive()
    root = tmp_path / "raw"
    assert fp.cached_ffiec(root)["status"].item() == "untracked"
    manual = fp.cached_ffiec(root, verify=True).row(0, named=True)
    assert manual["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert manual["downloaded_at_utc"] is None
    path.with_suffix(".zip.dcf").write_text("URL: nope\n")
    assert fp.cached_ffiec(root)["status"].item() == "invalid_receipt"
    path.write_bytes(b"broken")
    assert fp.cached_ffiec(root, verify=True)["status"].item() == "unreadable"
    path.write_bytes(b"")
    assert fp.cached_ffiec(root)["status"].item() == "empty"


def test_stale_receipt_no_false_download_time(tmp_path, archive, collector):
    payload = archive().read_bytes()
    collector.download.return_value = BytesIO(payload)
    path = fp.download_ffiec_file(PERIOD, raw_data_dir=tmp_path)
    receipt = path.with_suffix(".zip.dcf")
    receipt.write_text(
        receipt.read_text().replace(
            hashlib.sha256(payload).hexdigest(), "b" * 64
        )
    )
    check = fp.cached_ffiec(tmp_path, verify=True).row(0, named=True)
    assert check["status"] == "mismatch"
    assert check["downloaded_at_utc"] is None
    fp.ffiec_process(path, data_dir=tmp_path)
    report = fp.check_ffiec(PERIOD, data_dir=tmp_path)
    assert report["sha256"] == check["sha256"]
    assert report["downloaded_at_utc"] is None


@pytest.mark.parametrize(
    ("schedules", "n"), [("por", 1), (["RC"], 6), (["RC", "POR"], 7)]
)
def test_subset_inventory(archive, tmp_path, schedules, n):
    opts = dict(data_dir=tmp_path, schedules=schedules)
    fp.ffiec_process(archive(), **opts)
    assert fp.local_ffiec_periods(tmp_path).is_empty()
    report = fp.check_ffiec(PERIOD, **opts)
    assert report["n_tables"] == n and report["complete"]
    assert report["provenance"] == "consistent"
    assert report["downloaded_at_utc"] is None
    assert fp.local_ffiec_periods(**opts).row(0, named=True) == report


def test_mixed_builds_and_wrong_table(tmp_path, archive):
    path = archive()
    fp.ffiec_process(path, data_dir=tmp_path)
    root = tmp_path / "ffiec"
    por = root / "por_20240331.parquet"
    first = por.read_bytes()
    fp.ffiec_process(path, data_dir=tmp_path)
    for data in (first, (root / "ffiec_str_20240331.parquet").read_bytes()):
        por.write_bytes(data)
        report = fp.check_ffiec(PERIOD, data_dir=tmp_path)
        assert report["complete"] and report["provenance"] == "inconsistent"
        assert report["file"] is None and report["sha256"] is None


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("ffiec_source_bytes", "-1"),
        ("ffiec_schema_sha256", "bad"),
        ("ffiec_source_sha256", "bad"),
        ("ffiec_period", "2023-12-31"),
        ("converted_at_utc", "yesterday"),
        ("downloaded_at_utc", "2024-04-01T00:00:00Z"),
    ],
)
def test_invalid_provenance_in_readable_file(archive, tmp_path, key, value):
    fp.ffiec_process(archive(), data_dir=tmp_path, schedules="por")
    folder = tmp_path / "ffiec/subsets/por"
    por = folder / "por_20240331.parquet"
    fields = fp.ffiec_file_metadata(por)
    table = pq.read_table(por).replace_schema_metadata(fields | {key: value})
    pq.write_table(table, por)
    report = fp.check_ffiec(PERIOD, data_dir=tmp_path, schedules="por")
    assert report["complete"] and report["provenance"] == "inconsistent"
    assert report["sha256"] is None


def test_cli_reports(tmp_path, archive, capsys):
    path = archive()
    opts = ["--data-dir", str(tmp_path), "--json"]
    args = ["cached", "--raw-data-dir", str(tmp_path / "raw")]
    assert main([*args, "--verify", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["sha256"]
    assert main(["check-period", PERIOD, *opts]) == 1
    assert not json.loads(capsys.readouterr().out)["complete"]
    for _ in range(2):
        assert main(["convert", str(path), "--archive", *opts]) == 0
        capsys.readouterr()
    assert list((tmp_path / "ffiec/archive").glob("*/por_*.parquet"))
    assert main(["periods", "--table", "por", *opts]) == 0
    assert json.loads(capsys.readouterr().out)[0]["n_tables"] == 1
    assert main(["check-period", PERIOD, *opts]) == 0
    assert json.loads(capsys.readouterr().out)["complete"]
    por = str(tmp_path / "ffiec/por_20240331.parquet")
    assert main(["metadata", por, "--json"]) == 0
    assert (
        json.loads(capsys.readouterr().out)["ffiec_source_file"] == path.name
    )

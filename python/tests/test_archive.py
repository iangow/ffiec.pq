from io import BytesIO
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import polars as pl
import pytest
from conftest import RC, schedule

import ffiec_pq as fp
from ffiec_pq import _archive

DATE = "20240331"


def _contents(root):
    return {
        p.name: p.read_bytes()
        for p in root.iterdir()
        if p.is_file() and not p.name.startswith(".")
    }


def test_replaced_zip_and_receipt(tmp_path, archive, collector):
    opts = dict(raw_data_dir=tmp_path, archive=True)
    payload = archive().read_bytes()
    collector.download.return_value = BytesIO(payload)
    path = fp.download_ffiec_file(DATE, **opts)
    root = path.parent
    assert fp.download_ffiec_file(DATE, **opts) == path
    collector.download.assert_called_once()
    collector.download.return_value = BytesIO(payload)
    fp.download_ffiec_file(DATE, **opts, force=True)
    assert not (root / "archive").exists()
    previous = _contents(root)
    collector.download.return_value = BytesIO(b"not a ZIP")
    with pytest.raises(BadZipFile):
        fp.download_ffiec_file(DATE, **opts, force=True)
    assert _contents(root) == previous
    assert not (root / "archive").exists()
    new = archive(rc=schedule("RCON2170", "1\t1")).read_bytes()
    collector.download.return_value = BytesIO(new)
    fp.download_ffiec_file(DATE, **opts, force=True)
    assert path.read_bytes() == new
    (saved,) = (root / "archive").iterdir()
    assert _contents(saved) == previous
    assert (
        fp.cached_ffiec(saved, schema=None, verify=True)["status"].item()
        == "verified"
    )
    assert fp.cached_ffiec(tmp_path, verify=True)["status"].to_list() == [
        "verified"
    ]
    assert fp.ffiec_list_zips(tmp_path).height == 1


def test_snapshots_cover_only_replacements_and_are_reusable(archive, tmp_path):
    root = tmp_path / "ffiec"
    path = archive()
    fp.ffiec_process(path, data_dir=tmp_path, archive=True)
    assert not (root / "archive").exists()
    old = {p.name: p.read_bytes() for p in root.glob("*_20240331.parquet")}
    previous = fp.check_ffiec(DATE, data_dir=tmp_path)
    for value in (3, 5):
        path = archive(rc=schedule("RCON2170", f"1\t{value}"))
        fp.ffiec_process(path, data_dir=tmp_path, archive=True)
    saved = sorted((root / "archive").iterdir())
    assert len(saved) == 2
    assert _contents(saved[0]) == old
    assert fp.check_ffiec(DATE, data_dir=saved[0], schema=None) == previous
    assert fp.ffiec_list_pqs(tmp_path).height == 7
    assert fp.local_ffiec_periods(tmp_path).height == 1
    current = fp.ffiec_scan_pqs("ffiec_float", data_dir=tmp_path)
    assert current.collect()["value"].to_list() == [5.0]


def test_archive_old_r_files_and_log(tmp_path, archive):
    root = tmp_path / "ffiec"
    root.mkdir()
    old = root / "por_20240331.parquet"
    pl.DataFrame({"x": [2]}).write_parquet(old)
    log = root / "ffiec_process_data.parquet"
    log.write_bytes(b"old log")
    prior = _contents(root)
    fp.ffiec_process(
        archive(), data_dir=tmp_path, archive=True, keep_process_data=True
    )
    assert {
        p.name: p.read_bytes() for p in (root / "archive").glob("*/*")
    } == prior
    assert fp.ffiec_file_metadata(old)["ffiec_table"] == "por"


def test_failed_parse_never_creates_snapshot(tmp_path, archive):
    root = tmp_path / "ffiec"
    fp.ffiec_process(archive(), data_dir=tmp_path)
    before = _contents(root)
    with pytest.raises(ValueError):
        fp.ffiec_process(archive({RC: ""}), data_dir=tmp_path, archive=True)
    assert _contents(root) == before
    assert not (root / "archive").exists()


def test_failed_copy_keeps_all_prior_files(tmp_path, archive, monkeypatch):
    root = tmp_path / "ffiec"
    fp.ffiec_process(archive(), data_dir=tmp_path)
    before = _contents(root)
    real_copy = _archive.shutil.copy2

    def fail_second(source, target):
        if source.name.startswith("ffiec_date"):
            raise OSError("no space")
        return real_copy(source, target)

    monkeypatch.setattr(_archive.shutil, "copy2", fail_second)
    with pytest.raises(OSError, match="no space"):
        fp.ffiec_process(archive(), data_dir=tmp_path, archive=True)
    assert _contents(root) == before
    assert not (root / "archive").exists()
    assert not list(root.glob(".ffiec-backup-*"))


@pytest.mark.parametrize("keep", [True, False])
def test_mid_install_failure_rolls_back(archive, tmp_path, monkeypatch, keep):
    root = tmp_path / "ffiec"
    fp.ffiec_process(archive(), data_dir=tmp_path)
    (root / "ffiec_bool_20240331.parquet").unlink()
    before = _contents(root)
    replace = Path.replace

    def fail(self, target):
        if self.name.startswith("ffiec_float_") and target.parent == root:
            raise OSError("promotion failed")
        return replace(self, target)

    monkeypatch.setattr(Path, "replace", fail)
    with pytest.raises(OSError, match="promotion failed"):
        fp.ffiec_process(archive(), data_dir=tmp_path, archive=keep)
    assert _contents(root) == before
    assert not list(root.glob("archive/*"))
    assert not list(root.glob(".ffiec-backup-*"))


def test_receipt_failure_rolls_back_zip(
    archive, tmp_path, collector, monkeypatch
):
    root = tmp_path / "ffiec"
    collector.download.return_value = BytesIO(archive().read_bytes())
    fp.download_ffiec_file(DATE, raw_data_dir=tmp_path)
    before = _contents(root)
    replace = Path.replace

    def fail(self, target):
        if self.suffix == ".dcf":
            raise OSError("receipt failed")
        return replace(self, target)

    monkeypatch.setattr(Path, "replace", fail)
    payload = archive(rc=schedule("RCON2170", "1\t6")).read_bytes()
    collector.download.return_value = BytesIO(payload)
    with pytest.raises(OSError, match="receipt failed"):
        fp.download_ffiec_file(
            DATE, raw_data_dir=tmp_path, archive=True, force=True
        )
    assert _contents(root) == before
    assert not list(root.glob("archive/*"))


def test_xbrl_archive(tmp_path):
    path = tmp_path / "FFIEC CDR Call Bulk XBRL 03312024.zip"
    opts = dict(data_dir=tmp_path, archive=True)
    for val in ("1", "2"):
        with ZipFile(path, "w") as z:
            z.writestr(
                "FFIEC CDR Call FI 1(ID RSSD) 03312024.xbrl.xml",
                '<xbrl xmlns:cc="urn:cc"><cc:RCON2170 '
                f'contextRef="CI_1_2024-03-31">{val}</cc:RCON2170></xbrl>',
            )
        fp.ffiec_process_xbrls(path, **opts)
    report = fp.check_ffiec(DATE, data_dir=tmp_path, format="xbrl")
    assert report["provenance"] == "consistent" and report["n_tables"] == 1
    (old,) = (tmp_path / "ffiec/archive").glob("*/xbrl_*.parquet")
    assert pl.read_parquet(old)["value"].item() == "1"
    assert (
        fp.ffiec_file_metadata(old)["ffiec_source_sha256"] != report["sha256"]
    )
    assert fp.local_ffiec_periods(tmp_path).is_empty()

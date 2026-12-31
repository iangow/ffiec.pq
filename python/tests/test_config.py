import json
import os
from pathlib import Path

import pytest

import ffiec_pq as fp
from ffiec_pq._cli import main


@pytest.fixture
def project(monkeypatch, tmp_path):
    for key in ("DATA_DIR", "RAW_DATA_DIR", "PYTHON_DOTENV_DISABLED"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("OTHER=private\n")
    return tmp_path


def test_missing_and_offline_doctor(project, capsys, monkeypatch):
    monkeypatch.setattr("ffiec_pq.config.find_spec", lambda name: None)
    assert main(["doctor", "--json"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info == fp.doctor()
    assert info["data_dir"] is None
    assert not info["download_available"]
    assert not info["raw_data_dir_configured"]
    assert main(["doctor"]) == 0
    report = capsys.readouterr().out
    assert "not configured" in report and "private" not in report
    assert list(project.iterdir()) == [project / ".env"]


def test_precedence_and_readers(project, monkeypatch, archive):
    monkeypatch.setenv("DATA_DIR", str(project / "env"))
    (project / ".env").write_text("DATA_DIR=project\n")
    (project / "sub").mkdir()
    monkeypatch.chdir(project / "sub")
    assert fp.doctor()["data_dir_source"] == ".env"
    assert fp.ffiec_data_dir() == Path.cwd() / "project"
    path = archive()
    fp.configure(raw_data_dir=project / "raw", data_dir="results")
    assert fp.ffiec_data_dir("other") == Path.cwd() / "other"
    assert fp.ffiec_raw_data_dir() == project / "raw"
    assert fp.doctor()["data_dir_source"] == "session"
    assert not fp.doctor()["data_dir_exists"]
    assert not (Path.cwd() / ".env").exists()
    assert fp.ffiec_list_zips()["zipfile"].item() == str(path)
    assert fp.update_ffiec(offline=True)["rebuild"].item()
    assert fp.doctor()["data_dir_ffiec_exists"]
    assert fp.ffiec_scan_pqs("por").collect().height == 2
    assert os.environ["DATA_DIR"] == str(project / "env")
    fp.reset_config()
    assert fp.doctor()["data_dir_source"] == ".env"
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    assert fp.ffiec_data_dir() == project / "env"


def test_prompt_only_missing_and_save(project, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(project / "set"))
    replies = iter(["my bank's zip files", "yes"])
    monkeypatch.setattr("builtins.input", lambda _: next(replies))
    assert fp.configure() == project / ".env"
    fp.reset_config()
    expected = project / "my bank's zip files"
    assert fp.ffiec_raw_data_dir() == expected
    assert fp.doctor()["data_dir_source"] == "environment"
    assert fp.configure() is None
    assert main(["doctor", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["raw_data_dir"] == str(expected)
    contents = (project / ".env").read_text()
    assert "OTHER=private" in contents
    assert not (project / "raw").exists()
    assert "RAW_DATA_DIR" not in os.environ


def test_decline_and_reset(project, monkeypatch):
    replies = iter(["", "raw zips", "n"])
    monkeypatch.setattr("builtins.input", lambda _: next(replies))
    assert fp.configure() is None
    assert fp.ffiec_data_dir() == project / "pq"
    assert fp.ffiec_raw_data_dir() == project / "raw zips"
    assert (project / ".env").read_text() == "OTHER=private\n"
    fp.reset_config()
    assert not fp.doctor()["data_dir_configured"]


def test_save_is_atomic(project, monkeypatch):
    monkeypatch.setattr("builtins.input", lambda _: "yes")
    with pytest.raises(ValueError):
        fp.configure(data_dir="pq", raw_data_dir="bad\npath", save=True)
    assert (project / ".env").read_text() == "OTHER=private\n"
    assert fp.doctor()["data_dir"] is None
    sub = project / "child"
    sub.mkdir()
    (sub / ".env").symlink_to(project / ".env")
    monkeypatch.chdir(sub)
    with pytest.raises(ValueError, match="regular"):
        fp.configure(data_dir="pq", save=True)
    assert (project / ".env").read_text() == "OTHER=private\n"
    assert fp.doctor()["data_dir"] is None


def test_no_stdin(project, monkeypatch):
    def eof(prompt):
        raise EOFError

    monkeypatch.setattr("builtins.input", eof)
    with pytest.raises(ValueError, match="directly"):
        fp.configure()
    assert fp.configure(data_dir="folder", save=True) is None
    assert fp.ffiec_data_dir() == project / "folder"
    assert (project / ".env").read_text() == "OTHER=private\n"

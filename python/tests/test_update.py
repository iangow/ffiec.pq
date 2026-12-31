"""Offline tests of discovery, refresh, recovery and CLI defaults."""

import json
from datetime import date, datetime
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile

import polars as pl
import pytest
from conftest import RC, schedule

import ffiec_pq as fp
from ffiec_pq import update
from ffiec_pq._cli import main

PERIOD = date(2024, 3, 31)
RELEASE = date(2024, 5, 15)
NEXT = date(2024, 6, 15)


def _listing(*dates):
    return [
        SimpleNamespace(date=datetime.combine(d, datetime.min.time()))
        for d in dates
    ]


def _zip(period=PERIOD, value=3, *, repack=False):
    dt = period.strftime("%m%d%Y")
    txt = {
        f"FFIEC CDR Call Bulk POR {dt}.txt": (
            '"IDRSSD"\tFDIC Certificate Number\tFinancial Institution '
            "Zip Code\tLast Date/Time Submission Updated On\r\n"
            "1\t0\t01007\t2024-04-01T12:34:00\r\n"
        ),
        RC.replace("03312024", dt): schedule("RCON2170", f"1\t{value}"),
    }
    buf = BytesIO()
    with ZipFile(buf, "w", compression=0 if repack else ZIP_DEFLATED) as z:
        for name in reversed(txt) if repack else txt:
            z.writestr(name, txt[name])
    return buf.getvalue()


@pytest.fixture
def opts(tmp_path, collector, monkeypatch):
    collector.select_product.return_value = _listing(PERIOD)
    collector._call_updated = RELEASE
    data = _zip()
    collector.download.side_effect = lambda **kwargs: BytesIO(data)
    monkeypatch.setattr(update, "sleep", Mock())
    return dict(raw_data_dir=tmp_path / "cache", data_dir=tmp_path / "pq")


def _dirs(opts):
    return opts["raw_data_dir"] / "ffiec", opts["data_dir"] / "ffiec"


def _contents(root):
    return {
        p.relative_to(root): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }


def test_first_run_and_repeat(opts, collector, monkeypatch):
    plan = fp.update_ffiec(**opts, dry_run=True)
    assert plan.to_dicts() == [
        {
            "date": PERIOD,
            "format": "tsv",
            "call_updated": RELEASE,
            "reason": "missing",
            "download": True,
            "rebuild": True,
        }
    ]
    collector.download.assert_not_called()
    assert not any(path.exists() for path in opts.values())
    assert fp.update_ffiec(**opts).equals(plan)
    raw, pq = _dirs(opts)
    files = _contents(raw), _contents(pq)
    row = fp.cached_ffiec(raw, schema=None, verify=True).row(0, named=True)
    report = fp.check_ffiec(PERIOD, data_dir=pq, schema=None)
    assert row["status"] == "verified"
    assert row["call_updated"] == report["call_updated"] == RELEASE
    assert row["content_sha256"] == report["content_sha256"]
    assert len(report["content_sha256"]) == 64
    assert "Call-Updated: 2024-05-15" in next(raw.glob("*.dcf")).read_text()

    def fail(*args, **kwargs):
        pytest.fail("No need to decompress on a cache hit")

    monkeypatch.setattr(ZipFile, "__init__", fail)
    assert fp.update_ffiec(**opts).is_empty()
    assert fp.update_ffiec(**opts, dry_run=True).schema == plan.schema
    assert (_contents(raw), _contents(pq)) == files
    collector.download.assert_called_once()


def test_window_applied_before_period_filter(opts, collector):
    dates = [
        date(y, m, d)
        for y in range(2018, 2024)
        for m, d in [(3, 31), (6, 30), (9, 30), (12, 31)]
    ] + [PERIOD]
    collector.select_product.return_value = _listing(*dates, PERIOD)
    # Simulate complete pre-provenance roster-only subsets.
    _, pq = _dirs(opts)
    root = pq / "subsets/por"
    root.mkdir(parents=True)
    for d in dates:
        pl.DataFrame({"x": [1]}).write_parquet(
            root / f"por_{d:%Y%m%d}.parquet"
        )
    opts = opts | dict(dry_run=True, schedules="por")
    plan = fp.update_ffiec(**opts)
    assert plan["date"].to_list() == dates[:0:-1]
    assert set(plan["reason"]) == {"unknown_provenance"}
    assert fp.update_ffiec(**opts, periods=dates[0]).is_empty()
    assert fp.update_ffiec(**opts, refresh="all").height == 25
    assert fp.update_ffiec(**opts, refresh=0).is_empty()
    assert fp.update_ffiec(**opts, refresh=1)["date"].item() == PERIOD
    (root / "por_20180331.parquet").unlink()
    assert fp.update_ffiec(**opts, refresh=0)["date"].item() == dates[0]
    assert fp.update_ffiec(**opts).height == 25
    collector.download.assert_not_called()


def test_changed_quarter_archives_both_by_default(opts, collector):
    raw, pq = _dirs(opts)
    fp.update_ffiec(**opts)
    before = fp.check_ffiec(PERIOD, data_dir=pq, schema=None)
    original = next(raw.glob("*.zip")).read_bytes()
    collector._call_updated = NEXT
    new = _zip(value=456)
    collector.download.side_effect = lambda **kwargs: BytesIO(new)
    files = _contents(raw), _contents(pq)
    plan = fp.update_ffiec(**opts, dry_run=True)
    assert plan["download"].item() and plan["rebuild"].item() is None
    assert plan["reason"].item() == "refresh"
    assert files == (_contents(raw), _contents(pq))
    result = fp.update_ffiec(**opts)
    assert result["rebuild"].item() and result["download"].item()
    assert next(raw.glob("*.zip")).read_bytes() == new
    (old,) = (raw / "archive").glob("*/*.zip")
    assert old.read_bytes() == original
    assert (
        fp.cached_ffiec(old.parent, schema=None, verify=True)[
            "call_updated"
        ].item()
        == RELEASE
    )
    (saved,) = (pq / "archive").iterdir()
    assert len(list(saved.glob("*.parquet"))) == 7
    assert fp.check_ffiec(PERIOD, data_dir=saved, schema=None) == before
    assert (
        fp.check_ffiec(PERIOD, data_dir=pq, schema=None)["call_updated"]
        == NEXT
    )
    assert (
        pl.read_parquet(pq / "ffiec_float_20240331.parquet")["value"].item()
        == 456
    )
    assert fp.update_ffiec(**opts).is_empty()
    assert collector.download.call_count == 2


@pytest.mark.parametrize("repack", [True, False])
def test_same_source_renews_receipt_only(opts, collector, repack):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    old = _contents(pq)
    collector._call_updated = NEXT
    if repack:
        data = _zip(repack=True)
        collector.download.side_effect = lambda **kwargs: BytesIO(data)
    result = fp.update_ffiec(**opts)
    assert result["download"].item() and not result["rebuild"].item()
    assert (raw / "archive").exists() == repack
    assert fp.cached_ffiec(raw, schema=None)["call_updated"].item() == NEXT
    assert fp.update_ffiec(**opts).is_empty()
    assert _contents(pq) == old
    assert collector.download.call_count == 2


def test_missing_or_unknown_release_is_conservative(opts, collector):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    sidecar = next(raw.glob("*.dcf"))
    legacy = [
        line
        for line in sidecar.read_text().splitlines()
        if not line.startswith(("Call-Updated:", "Content-SHA256:"))
    ]
    sidecar.write_text("\n".join(legacy) + "\n")
    assert fp.cached_ffiec(raw, schema=None)["status"].item() == "recorded"
    assert fp.update_ffiec(**opts)["download"].item()
    collector._call_updated = None
    for _ in range(2):
        row = fp.update_ffiec(**opts).row(0, named=True)
        assert row["call_updated"] is None
        assert row["download"] and not row["rebuild"]
    assert not (pq / "archive").exists()


def test_corrupt_zip_repaired_even_at_same_size(opts, collector):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    old = _contents(pq)
    zipfile = next(raw.glob("*.zip"))
    bad = b"x" * zipfile.stat().st_size
    zipfile.write_bytes(bad)
    plan = fp.update_ffiec(**opts)
    assert plan["reason"].item() == "invalid_zip"
    assert plan["download"].item() and not plan["rebuild"].item()
    assert next((raw / "archive").glob("*/*.zip")).read_bytes() == bad
    assert _contents(pq) == old


@pytest.mark.parametrize("problem", ["missing", "damaged", "mixed"])
def test_repair_entire_quarter_from_cache(opts, collector, problem):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    por = pq / "por_20240331.parquet"
    if problem == "missing":
        por.unlink()
    elif problem == "damaged":
        por.write_bytes(b"bad footer")
    else:
        pl.DataFrame({"x": [7]}).write_parquet(por)
    row = fp.update_ffiec(**opts, refresh=0).row(0, named=True)
    assert row["rebuild"] and not row["download"]
    assert row["reason"] == (
        "inconsistent" if problem == "mixed" else "incomplete"
    )
    assert not (raw / "archive").exists()
    assert (
        fp.check_ffiec(PERIOD, data_dir=pq, schema=None)["provenance"]
        == "consistent"
    )
    collector.download.assert_called_once()


def test_interrupted_build_resumes_from_new_receipt(
    opts, collector, monkeypatch
):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    prior = _contents(pq)
    collector._call_updated = NEXT
    collector.download.side_effect = lambda **kwargs: BytesIO(_zip(value=8))
    with monkeypatch.context() as m:
        m.setattr(update, "ffiec_process", Mock(side_effect=OSError("stop")))
        with pytest.raises(OSError, match="stop"):
            fp.update_ffiec(**opts)
    assert _contents(pq) == prior
    row = fp.update_ffiec(**opts).row(0, named=True)
    assert row["reason"] == "source_changed"
    assert not row["download"] and row["rebuild"]
    assert fp.update_ffiec(**opts).is_empty()
    assert collector.download.call_count == 2
    assert len(list((raw / "archive").iterdir())) == 1


def test_multi_quarter_retry_skips_finished_downloads(opts, collector):
    old = date(2023, 12, 31)
    collector.select_product.return_value = _listing(old, PERIOD)
    earlier, latest = _zip(old), _zip(PERIOD)
    collector.download.side_effect = [BytesIO(latest), BytesIO(earlier)]
    assert fp.update_ffiec(**opts)["date"].to_list() == [PERIOD, old]
    update.sleep.assert_called_once_with(1)

    collector._call_updated = NEXT
    collector.download.side_effect = [
        BytesIO(_zip(PERIOD, value=55)),
        OSError("interrupted"),
        BytesIO(earlier),
    ]
    with pytest.raises(OSError, match="interrupted"):
        fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    cache = fp.cached_ffiec(raw, schema=None)
    assert cache["call_updated"].to_list() == [RELEASE, NEXT]
    saved = _contents(pq)
    assert fp.update_ffiec(**opts, dry_run=True)["date"].to_list() == [old]
    resumed = fp.update_ffiec(**opts)
    assert resumed["date"].to_list() == [old]
    assert not resumed["rebuild"].item()
    assert fp.update_ffiec(**opts).is_empty()
    assert collector.download.call_count == 5
    assert _contents(pq) == saved
    assert len(list((pq / "archive").iterdir())) == 1


def test_failed_fetch_leaves_both_repositories_alone(opts, collector):
    fp.update_ffiec(**opts)
    raw, pq = _dirs(opts)
    files = _contents(raw), _contents(pq)
    collector._call_updated = NEXT
    collector.download.side_effect = lambda **kwargs: BytesIO(b"broken")
    with pytest.raises(BadZipFile):
        fp.update_ffiec(**opts)
    assert files == (_contents(raw), _contents(pq))


def test_offline_and_force_controls(opts, collector):
    fp.update_ffiec(**opts, schedules="por")
    assert not fp.update_ffiec(**opts, force_download=True, schedules="por")[
        "rebuild"
    ].item()
    collector.reset_mock()
    raw, pq = _dirs(opts)
    assert fp.update_ffiec(**opts, offline=True)["rebuild"].item()
    assert fp.update_ffiec(**opts, offline=True).is_empty()
    row = fp.update_ffiec(
        **opts,
        periods="20240331",
        offline=True,
        force_rebuild=True,
        archive=False,
    ).row(0, named=True)
    assert row["rebuild"] and not row["download"]
    assert not (pq / "archive").exists()
    assert (pq / "subsets/por/por_20240331.parquet").exists()
    assert not (raw / "archive").exists()
    collector.select_product.assert_not_called()
    collector.download.assert_not_called()


def test_xbrl_and_cli(opts, collector, capsys):
    def payload(value):
        buf = BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr(
                "FFIEC CDR Call FI 37(ID RSSD) 03312024.xbrl.xml",
                '<xbrl xmlns:cc="urn:cc"><cc:RCON2170 '
                f'contextRef="CI_37_2024-03-31">{value}</cc:RCON2170></xbrl>',
            )
        return buf.getvalue()

    collector.download.side_effect = [BytesIO(payload(i)) for i in (1, 2, 3)]
    args = [
        "update",
        "--format",
        "xbrl",
        "--period",
        "2024-03-31",
        "--raw-data-dir",
        str(opts["raw_data_dir"]),
        "--data-dir",
        str(opts["data_dir"]),
        "--json",
    ]
    assert main([*args, "--refresh", "all", "--dry-run"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["download"]
    collector.download.assert_not_called()
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)[0]["rebuild"]
    assert main([*args, "--refresh", "0"]) == 0
    assert json.loads(capsys.readouterr().out) == []
    raw, pq = _dirs(opts)
    assert main([*args, "--force-download", "--no-archive"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["rebuild"]
    assert not (raw / "archive").exists()
    assert not (pq / "archive").exists()
    assert main([*args, "--force-download"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["rebuild"]
    assert next((raw / "archive").glob("*/*.zip"))
    assert next((pq / "archive").glob("*/xbrl_*.parquet"))
    assert fp.local_ffiec_periods(pq, schema=None).is_empty()


@pytest.mark.parametrize(
    "settings",
    [
        {"periods": []},
        {"periods": "2024-03-30"},
        {"format": "csv"},
        {"schedules": "RC", "format": "xbrl"},
        {"refresh": -1},
        {"refresh": True},
        {"refresh": "bad"},
        {"offline": True, "force_download": True},
    ],
)
def test_reject_bad_arguments_before_discovery(opts, collector, settings):
    with pytest.raises(ValueError):
        fp.update_ffiec(**opts, **settings)
    collector.select_product.assert_not_called()
    collector.download.assert_not_called()


def test_reject_unavailable_before_work(opts, collector):
    with pytest.raises(ValueError, match="unavailable"):
        fp.update_ffiec(**opts, periods=[PERIOD, "20240630"])
    with pytest.raises(FileNotFoundError, match="cached"):
        fp.update_ffiec(**opts, offline=True)
    collector.download.assert_not_called()
    assert not any(path.exists() for path in opts.values())

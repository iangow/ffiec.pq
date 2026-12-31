from datetime import UTC, date, datetime
from zipfile import ZipFile

import polars as pl
import pyarrow.parquet as pq
import pytest
from conftest import POR, RC, schedule

import ffiec_pq as fp
from ffiec_pq import _read

PART = "FFIEC CDR Call Schedule RCB 03312024({} of 2).txt"
RI = "FFIEC CDR Call Schedule RI 03312024.txt"


def test_conversion(archive, tmp_path, monkeypatch):
    path = archive()
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RAW_DATA_DIR", str(tmp_path / "raw"))
    monkeypatch.setattr(_read, "_BATCH", 1)
    assert fp.ffiec_list_zips().rows() == [(str(path), date(2024, 3, 31))]
    log = fp.ffiec_process()
    assert log["kind"].to_list() == ["por", "rc"]
    assert log["repairs"].to_list() == [[], ["coerced-invalid-dates"]]
    assert fp.ffiec_list_pqs().height == 7
    assert fp.ffiec_list_pqs(all_files=True).height == 10
    assert fp.ffiec_scan_pqs("ffiec_process_data").collect().equals(log)
    for table in ["ffiec_items", "ffiec_item_details"]:
        assert "item" in fp.ffiec_scan_pqs(table).collect_schema()
    values = {
        "float": (pl.Float64, [200.0, 0.09007299999999999, 0.0, -0.025]),
        "int": (pl.Int32, [5, 0]),
        "date": (pl.Date, [date(2024, 3, 31)]),
        "str": (pl.String, ["NA", "x"]),
        "bool": (pl.Boolean, [True, False]),
    }
    for dtype, (typ, expected) in values.items():
        name = "ffiec_" + dtype
        df = fp.ffiec_scan_pqs(name).sort("IDRSSD", "item").collect()
        assert df.dtypes == [pl.Int32, pl.Date, pl.String, typ]
        assert df["value"].to_list() == expected
        assert fp.ffiec_check_pq_keys(name, ["IDRSSD", "date", "item"])["ok"]
    assert not fp.ffiec_check_pq_keys("ffiec_float", ["IDRSSD"])["ok"]
    por = fp.ffiec_scan_pqs("por").collect()
    assert por["financial_institution_zip_code"].to_list() == ["01007", None]
    assert por["fdic_certificate_number"].to_list() == [None, "0042"]
    assert por["last_date_time_submission_updated_on"].to_list() == [
        datetime(2024, 4, 1, 16, 34, tzinfo=UTC),
        datetime(2024, 1, 10, 17, 34, tzinfo=UTC),
    ]
    result = fp.ffiec_check_pq_keys("por", "fdic_certificate_number")
    assert result["null_violations"] == {"fdic_certificate_number": 1}
    assert not result["ok"]
    path = tmp_path / "ffiec/ffiec_float_20240331.parquet"
    assert pq.read_metadata(path).num_row_groups > 1


def test_leverage_buffers(archive, tmp_path):
    path = archive(
        {
            "FFIEC CDR Call Schedule RCRI 03312024.txt": schedule(
                "RCFALE89\tRCFALE90",
                "1\t1.0000%\t2.8921%",
                "2\t0.0000%\t",
            ),
        }
    )
    options = dict(data_dir=tmp_path, schedules="rcri")
    fp.ffiec_process(path, **options)
    facts = fp.ffiec_scan_pqs("ffiec_float", **options).collect()
    assert facts.schema["value"] == pl.Float64
    assert facts.sort("IDRSSD", "item")["value"].to_list() == pytest.approx(
        [0.01, 0.028921, 0.0]
    )
    assert fp.ffiec_scan_pqs("ffiec_str", **options).collect().is_empty()


def test_lazy_pivot(archive, tmp_path):
    fp.ffiec_process(archive(), data_dir=tmp_path)
    facts = fp.ffiec_scan_pqs("ffiec_float", data_dir=tmp_path)
    pivot = fp.ffiec_pivot(facts, ["RCFD2170", "RCON2170"])
    assert isinstance(pivot, pl.LazyFrame)
    assert pivot.collect_schema().names() == [
        "IDRSSD",
        "date",
        "RCFD2170",
        "RCON2170",
    ]
    assert pivot.sort("IDRSSD").collect()["RCON2170"].to_list() == [200, 0]


def test_shared_items_and_disjoint_banks(archive, tmp_path):
    path = archive(
        {
            PART.format(2): schedule(
                "RCON2170\tRCFD2170", "3\t0\t10", "1\t200\t8"
            ),
            PART.format(1): schedule("RCON2170", "1\t200", "2\t500"),
        }
    )
    log = fp.ffiec_process(path, data_dir=tmp_path)
    assert log["n_parts"].to_list() == [1, 1, 2]
    facts = fp.ffiec_scan_pqs("ffiec_float", data_dir=tmp_path)
    total = facts.filter(pl.col("item") == "RCON2170")
    assert total.sort("IDRSSD").collect()["value"].to_list() == [200, 500, 0]
    index = fp.ffiec_scan_pqs("ffiec_schedules", data_dir=tmp_path)
    names = index.filter(pl.col("item") == "RCON2170").collect()
    assert names["schedule"].to_list() == [["rc", "rcb"]]
    assert not (tmp_path / "ffiec/ffiec_process_data.parquet").exists()


def test_text_repairs_and_unknown(archive, tmp_path):
    path = archive(
        {
            RI: schedule("TEXT6980\tNEWITEM", '2\t"abc"\nnext\tx\ty'),
        }
    )
    with pytest.warns(UserWarning, match="NEWITEM"):
        log = fp.ffiec_process(path, data_dir=tmp_path)
    assert log["repairs"].to_list()[-1] == ["tab-repair", "newline-gsub"]
    text = fp.ffiec_scan_pqs("ffiec_str", data_dir=tmp_path)
    assert text.filter(pl.col("IDRSSD") == 2).sort("item").collect()[
        "value"
    ].to_list() == ["x y", '"abc" next']


def test_subset_isolated(archive, tmp_path, monkeypatch):
    path = archive()
    fp.ffiec_process(path, data_dir=tmp_path)
    original = (tmp_path / "ffiec/ffiec_float_20240331.parquet").read_bytes()
    path = archive({RI: schedule("RCON2170", "1\t1234")})
    opened = []
    original_open = ZipFile.open

    def record(self, name, *args, **kwargs):
        opened.append(name)
        return original_open(self, name, *args, **kwargs)

    monkeypatch.setattr(ZipFile, "open", record)
    log = fp.ffiec_process(path, data_dir=tmp_path, schedules="RI")
    assert log["kind"].to_list() == ["ri"]
    assert set(opened) == {RI}
    assert (
        tmp_path / "ffiec/ffiec_float_20240331.parquet"
    ).read_bytes() == original
    subset = fp.ffiec_scan_pqs(
        "ffiec_float", data_dir=tmp_path, schedules="ri"
    )
    assert subset.collect()["value"].to_list() == [1234.0]
    with pytest.raises(ValueError, match="Missing schedule"):
        fp.ffiec_process(path, data_dir=tmp_path, schedules="rcl")
    with pytest.raises(ValueError, match="schedule names"):
        fp.ffiec_process(path, data_dir=tmp_path, schedules="../")


@pytest.mark.parametrize(
    ("extra", "error"),
    [
        ({PART.format(1): schedule("RCON2170", "1\t99")}, "multipart"),
        ({PART.format(3): "", PART.format(1): ""}, "multipart"),
        ({RI: schedule("RCON2170", "1\t100")}, "Conflicting"),
        ({RI: schedule("RCON2170", "1\tbad")}, "conversion"),
        ({RI: schedule("RCON2170", "1\t200", "1\t200")}, "duplicate IDRSSD"),
        ({RI: schedule("RCON2170", "\t200")}, "Missing"),
        ({RI: schedule("RCON7204", "2\t5.5%", "3\t0.5")}, "Mixed"),
        ({RI: schedule("RCON2170", "1\t23\t45")}, "fields"),
        ({RI: schedule("RCON2170", "1")}, "fields"),
        ({RI: schedule("RCON2170", "1\t2")[:-3]}, "Unterminated"),
        ({RI.replace("0331", "0630"): ""}, "Unexpected member"),
        ({POR: "IDRSSD\n1\n1\n"}, "Duplicate"),
        ({RC: ""}, "Invalid column"),
        ({POR: "IDRSSD\n"}, "No bank"),
        (
            {
                RI: schedule("TEXT6980", "1\tbroken\n2\tbank two"),
            },
            "Unterminated record before next ID",
        ),
    ],
)
def test_failure_preserves_previous_quarter(
    archive, tmp_path, monkeypatch, extra, error
):
    monkeypatch.setattr(_read, "_BATCH", 1)
    root = tmp_path / "ffiec"
    root.mkdir()
    original = root / "ffiec_float_20240331.parquet"
    original.write_bytes(b"old")
    with pytest.raises(ValueError, match=error):
        fp.ffiec_process(archive(extra), data_dir=tmp_path)
    assert list(root.iterdir()) == [original]
    assert original.read_bytes() == b"old"


def test_invalid_inputs(tmp_path, monkeypatch, archive):
    monkeypatch.delenv("RAW_DATA_DIR", raising=False)
    monkeypatch.delenv("DATA_DIR", raising=False)
    with pytest.raises(ValueError, match="RAW_DATA_DIR"):
        fp.ffiec_process(data_dir=tmp_path)
    with pytest.raises(ValueError, match="DATA_DIR"):
        fp.ffiec_process(archive())
    with pytest.raises(FileNotFoundError):
        fp.ffiec_process(raw_data_dir=tmp_path, data_dir=tmp_path)
    with pytest.raises(FileNotFoundError):
        fp.ffiec_scan_pqs("ffiec_float", data_dir=tmp_path)
    path = archive()
    with pytest.raises(ValueError, match="Multiple"):
        fp.ffiec_process([path, path], data_dir=tmp_path)

import json
from datetime import date
from zipfile import ZipFile

import polars as pl
import pytest

import ffiec_pq as fp
from ffiec_pq._cli import main

XML = """<xbrl xmlns:cc="http://example.org/concepts">
<cc:RCON2170 contextRef="CI_37_2024-03-31" unitRef="USD" decimals="0">
4000</cc:RCON2170>
<cc:TEXT6980 contextRef="CD_37_2024-03-31">A &amp; B</cc:TEXT6980>
</xbrl>"""


def test_xbrl(tmp_path):
    path = tmp_path / "FFIEC CDR Call Bulk XBRL 03312024.zip"
    with ZipFile(path, "w") as z:
        z.writestr("FFIEC CDR Call FI 37(ID RSSD) 03312024.xbrl.xml", XML)
        z.writestr("Readme.txt", "metadata")
    result = fp.ffiec_process_xbrls(path, data_dir=tmp_path)
    assert result["parquet"].item() == "xbrl_20240331.parquet"
    df = fp.ffiec_scan_pqs("xbrl", data_dir=tmp_path).collect()
    assert df.rows() == [
        (37, date(2024, 3, 31), "CI", "RCON2170", "USD", "0", "\n4000", 3),
        (37, date(2024, 3, 31), "CD", "TEXT6980", None, None, "A & B", 1),
    ]
    with ZipFile(path, "w") as z:
        z.writestr("bank.xbrl.xml", XML.replace("2024-03", "2023-03"))
    with pytest.raises(ValueError, match="context"):
        fp.ffiec_process_xbrls(path, data_dir=tmp_path)
    assert fp.ffiec_scan_pqs("xbrl", data_dir=tmp_path).collect().equals(df)


def test_cli(tmp_path, archive, capsys):
    path = archive()
    args = ["--json", "--data-dir", str(tmp_path)]
    assert main(["convert", str(path), *args]) == 0
    assert json.loads(capsys.readouterr().out)[1]["kind"] == "rc"
    assert main(["inventory", *args]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 9
    assert main(["check", "por", "IDRSSD", "date", *args]) == 0
    assert json.loads(capsys.readouterr().out)["ok"]
    assert main(["check", "ffiec_float", "date", *args]) == 1
    assert json.loads(capsys.readouterr().out)["pk_violations"]
    with pytest.raises(SystemExit, match="2"):
        main(["convert", *args])
    assert "--all" in capsys.readouterr().err


def test_scan_multiple_quarters_by_name(tmp_path):
    root = tmp_path / "ffiec"
    root.mkdir()
    pl.DataFrame({"x": [1]}).write_parquet(root / "por_20240331.parquet")
    pl.DataFrame({"x": [2], "y": [3]}).write_parquet(
        root / "por_20240630.parquet"
    )
    pl.DataFrame({"x": [0]}).write_parquet(root / "por_other_20240630.parquet")
    scan = fp.ffiec_scan_pqs("por", data_dir=tmp_path)
    assert isinstance(scan, pl.LazyFrame)
    assert scan.collect().rows() == [(1, None), (2, 3)]

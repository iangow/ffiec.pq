import sys
from types import SimpleNamespace
from unittest.mock import Mock
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

POR = "FFIEC CDR Call Bulk POR 03312024.txt"
RC = "FFIEC CDR Call Schedule RC 03312024.txt"


def schedule(cols, *rows):
    lines = ['"IDRSSD"\t' + cols, "\tDescription", *rows]
    return "".join(line + "\t\r\n" for line in lines)


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    import ffiec_pq as fp

    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    fp.reset_config()
    yield
    fp.reset_config()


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


@pytest.fixture
def archive(tmp_path):
    def create(extra=None, *, rc=None):
        path = (
            tmp_path
            / "raw/ffiec/FFIEC CDR Call Bulk All Schedules 03312024.zip"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        contents = {
            POR: (
                '"IDRSSD"\tFDIC Certificate Number\tFinancial Institution '
                "Zip Code\tLast Date/Time Submission Updated On\r\n"
                "1\t0\t01007\t2024-04-01T12:34:00\r\n"
                "2\t0042\t0\t2024-01-10T12:34:00\r\n"
            ),
            RC: rc
            if rc is not None
            else schedule(
                "RCON2170\tRCON7204\tRCON3561\tRCON6979\tRIAD9106\tRCON8678",
                "1\t200\t9.0073%\t5\ttrue\t20240331\tNA",
                "2\tCONF\t\t0\tfalse\t00000000\tCONF",
                "3\t0\t-2.5%\t\t\t20240231\t x ",
            ),
            "Readme.txt": "ignored",
        }
        with ZipFile(path, "w", ZIP_DEFLATED) as z:
            for name, data in (contents | (extra or {})).items():
                z.writestr(name, data)
        return path

    return create

"""Compare R and Python results for local TSV or XBRL ZIPs and fixtures."""

import subprocess
import sys
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import polars as pl
import pyarrow.parquet as pq
from polars.testing import assert_frame_equal

import ffiec_pq as fp
from ffiec_pq._provenance import write_receipt
from ffiec_pq.download import _validate

ROOT = Path(__file__).resolve().parents[2]
R_CODE = """
args <- commandArgs(trailingOnly = TRUE)
pkgload::load_all(".", quiet = TRUE)
schema <- arrow::read_parquet("python/src/ffiec_pq/data/ffiec_schema.parquet")
stopifnot(identical(ffiec_schema, schema))
kind <- args[3]
schedules <- if (args[4] != "*") strsplit(args[4], ",", fixed = TRUE)[[1]]
paths <- args[-(1:4)]
inventory <- local_ffiec_periods(args[2], schema = NULL, format = kind,
                                 schedules = schedules)
stopifnot(nrow(inventory) == length(paths), all(inventory$complete),
          all(inventory$provenance == "consistent"))
if (kind == "xbrl") {
    invisible(ffiec_process_xbrls(paths, data_dir = args[1], schema = NULL))
} else {
    log <- ffiec_process(paths, data_dir = args[1], schema = NULL,
                         schedules = schedules, keep_process_data = TRUE)
    stopifnot(all(log$ok))
}
"""


def compare(py, r):
    if py.name == "ffiec_process_data.parquet":
        assert_frame_equal(
            pl.read_parquet(py).sort("date", "kind"),
            pl.read_parquet(r).sort("date", "kind"),
            check_exact=True,
        )
        return
    assert pq.read_schema(py).equals(pq.read_schema(r)), py.name
    if py.stem[-8:].isdigit():
        source = fp.ffiec_file_metadata(py)
        other = fp.ffiec_file_metadata(r)
        # The schema fingerprint uses Arrow serialization, which can vary
        # across releases. Check the mapping itself in R above.
        for key in source.keys() - {
            "converted_at_utc",
            "ffiec_pq_version",
            "ffiec_schema_sha256",
        }:
            assert source[key] == other.get(key), (py.name, key)
    actual = pl.read_parquet(py)
    reference = pl.read_parquet(r)
    if "date" in actual.columns:
        keys = [
            col for col in ("IDRSSD", "date", "item") if col in actual.columns
        ]
        if py.name.startswith("xbrl_"):
            keys.append("schedule")
        actual = actual.sort(keys)
        reference = reference.sort(keys)
        assert not any(actual.select(keys).null_count().row(0))
        duplicates = pl.all_horizontal(pl.col(keys) == pl.col(keys).shift(1))
        assert not actual.select(duplicates.any()).item(), py.name
    assert_frame_equal(actual, reference, check_exact=True)
    print(f"{py.name}  {actual.height:,} rows matched", flush=True)


def xbrl_fixture(root):
    path = root / "FFIEC CDR Call Bulk XBRL 09302026.zip"
    with ZipFile(path, "w", ZIP_DEFLATED) as z:
        z.writestr(
            "FFIEC CDR Call FI 37(ID RSSD) 09302026.xbrl.xml",
            '<xbrl xmlns:cc="urn:cc">'
            '<cc:RCFALE89 contextRef="CI_37_2026-09-30" unitRef="PURE">'
            "0.0075</cc:RCFALE89>"
            '<cc:RCFALE90 contextRef="CI_37_2026-09-30" unitRef="PURE">'
            "0.028921</cc:RCFALE90></xbrl>",
        )
    hashes = _validate(path, date(2026, 9, 30), "xbrl", checksum=True)
    write_receipt(path, *hashes, date(2026, 12, 15))
    return path


def tsv_fixture(root):
    path = root / "FFIEC CDR Call Bulk All Schedules 09302026.zip"
    with ZipFile(path, "w", ZIP_DEFLATED) as z:
        z.writestr("Readme.txt", "Excluded from the content hash")
        z.writestr(
            "FFIEC CDR Call Bulk POR 09302026.txt",
            '"IDRSSD"\tFDIC Certificate Number\t'
            "Financial Institution Zip Code\r\n"
            "37\t0\t01007\r\n",
        )
        z.writestr(
            "FFIEC CDR Call Schedule RCR 09302026.txt",
            '"IDRSSD"\tRCFALE89\tRCFALE90\tRCON2170\t\r\n'
            "\tStandard\tBuffer\tAssets\t\r\n"
            "37\t0.7500%\t2.8921%\t999\t\r\n",
        )
    hashes = _validate(path, date(2026, 9, 30), "tsv", checksum=True)
    write_receipt(path, *hashes, date(2026, 12, 15))
    return path


def compare_archives(paths, kind, schedules=None):
    selection = ",".join(schedules) if schedules else "*"
    with TemporaryDirectory() as r, TemporaryDirectory() as py:
        if kind == "xbrl":
            fp.ffiec_process_xbrls(paths, data_dir=py, schema=None)
        else:
            fp.ffiec_process(
                paths,
                data_dir=py,
                schema=None,
                schedules=schedules,
                keep_process_data=True,
            )
        subprocess.run(
            [
                "Rscript",
                "--vanilla",
                "-e",
                R_CODE,
                r,
                py,
                kind,
                selection,
                *paths,
            ],
            cwd=ROOT,
            check=True,
        )
        inventory = fp.local_ffiec_periods(
            r, schema=None, format=kind, schedules=schedules
        )
        assert inventory.height == len(paths)
        assert inventory["complete"].all()
        assert (inventory["provenance"] == "consistent").all()

        def files(root):
            return {
                Path(p).name: Path(p)
                for p in fp.ffiec_list_pqs(
                    root, None, all_files=True, schedules=schedules
                )["full_name"]
            }

        python_files, r_files = files(py), files(r)
        assert python_files.keys() == r_files.keys()
        for name in sorted(python_files):
            compare(python_files[name], r_files[name])


def main(files):
    if files == ["--fixture"]:
        with TemporaryDirectory() as root:
            paths = [tsv_fixture(Path(root))]
            for selection in (None, ["POR"], ["RCR"], ["RCR", "por", "rcr"]):
                compare_archives(paths, "tsv", selection)
            compare_archives([xbrl_fixture(Path(root))], "xbrl")
        return
    kind = "tsv"
    if files and files[0] == "--xbrl":
        kind = "xbrl"
        files = files[1:]
    if not files:
        sys.exit("Usage: compare-r.py --fixture | [--xbrl] ZIP [ZIP ...]")
    paths = [Path(arg).expanduser().resolve(strict=True) for arg in files]
    compare_archives(paths, kind)


if __name__ == "__main__":
    main(sys.argv[1:])

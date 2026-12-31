"""Compare fresh R and Python results from identical local TSV ZIPs."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
import pyarrow.parquet as pq
from polars.testing import assert_frame_equal

import ffiec_pq as fp

ROOT = Path(__file__).resolve().parents[2]
R_CODE = """
args <- commandArgs(trailingOnly = TRUE)
pkgload::load_all(".", quiet = TRUE)
log <- ffiec_process(
    zipfiles = args[-1], raw_data_dir = args[1], data_dir = args[1],
    schema = NULL, keep_process_data = TRUE
)
stopifnot(all(log$ok))
"""


def compare(py, r):
    if py.name == "ffiec_process_data.parquet":
        # R logs transient wide files. Python logs the lasting schedule index.
        def log(path):
            return (
                pl.read_parquet(path)
                .drop("parquet")
                .with_columns(pl.col("n_parts").cast(pl.Int32))
                .sort("date", "kind")
            )

        assert_frame_equal(log(py), log(r))
        return
    assert pq.read_schema(py).equals(pq.read_schema(r)), py.name
    actual = pl.read_parquet(py)
    reference = pl.read_parquet(r)
    if "date" in actual.columns:
        keys = [
            col for col in ("IDRSSD", "date", "item") if col in actual.columns
        ]
        actual = actual.sort(keys)
        reference = reference.sort(keys)
        assert not any(actual.select(keys).null_count().row(0))
        duplicates = pl.all_horizontal(pl.col(keys) == pl.col(keys).shift(1))
        assert not actual.select(duplicates.any()).item(), py.name
    assert_frame_equal(actual, reference, check_exact=True)
    print(f"{py.name}  {actual.height:,} rows matched", flush=True)


def main(files):
    if not files:
        sys.exit("Usage: uv run python scripts/compare-r.py ZIP [ZIP ...]")
    paths = [Path(arg).expanduser().resolve(strict=True) for arg in files]
    with TemporaryDirectory() as r, TemporaryDirectory() as py:
        fp.ffiec_process(
            paths, data_dir=py, schema=None, keep_process_data=True
        )
        subprocess.run(
            ["Rscript", "--vanilla", "-e", R_CODE, r, *paths],
            cwd=ROOT,
            check=True,
        )
        python_files = {p.name for p in Path(py).glob("*.parquet")}
        assert python_files == {p.name for p in Path(r).glob("*.parquet")}
        for name in sorted(python_files):
            compare(Path(py) / name, Path(r) / name)


if __name__ == "__main__":
    main(sys.argv[1:])

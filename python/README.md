# ffiec_pq

Convert [FFIEC Call Report bulk files](https://cdr.ffiec.gov/public/pws/downloadbulkdata.aspx)
to the quarterly Parquet tables used by the [R package](https://github.com/iangow/ffiec.pq).
Read either package's output with Polars. All local operations work offline.

## Install

Use Python 3.12 or later. From the repository root, run

```sh
cd python
uv sync --locked --extra download
uv run --locked --extra download ffiec-pq --help
```

For a local install in another project, use
`uv add /path/to/ffiec.pq/python` or
`python -m pip install '/path/to/ffiec.pq/python[download]'`.
The optional `download` extra installs `ffiec-data-collector`.
In a checkout, use `uv run --locked --extra download python` for the
interactive examples below.
A source checkout needs the Parquet resources under `src/ffiec_pq/data`
from Git LFS. A built wheel includes those resources.

## One quarter

Use separate parents for ZIPs and Parquet. Explicit arguments override
`RAW_DATA_DIR` and `DATA_DIR`. Both packages append `ffiec/` to each
parent. Use `schema=None` in Python for direct paths.

```python
import ffiec_pq as fp

print(fp.available_ffiec().head(4))
path = fp.download_ffiec_file("2025-12-31", raw_data_dir="./raw")
log = fp.ffiec_process(path, data_dir="./pq")
print(log.select("date", "kind", "n_parts", "repairs"))
```

If you already have the ZIP, pass its path directly to `ffiec_process`.
Use the original filename, e.g. `FFIEC CDR Call Bulk All Schedules 12312025.zip`.
To convert all local TSV quarters, call
`fp.ffiec_process(raw_data_dir="./raw", data_dir="./pq")`.
This rebuilds the quarterly tables and saves `ffiec_process_data.parquet`.
With explicit paths, set `keep_process_data=True` to save the log for
that run. Saving a log replaces the previous log.

```python
import polars as pl

facts = fp.ffiec_scan_pqs("ffiec_float", data_dir="./pq")
assets = fp.ffiec_pivot(facts, ["RCFD2170", "RCON2170"]).select(
    "IDRSSD", "date", assets=pl.coalesce("RCFD2170", "RCON2170")
)
print(assets.sort("assets", descending=True).head(5).collect())

check = fp.ffiec_check_pq_keys(
    "ffiec_float", ["IDRSSD", "date", "item"], data_dir="./pq"
)
assert check["ok"], check
```

`ffiec_scan_pqs` returns a Polars LazyFrame. Use an exact table name
such as `por`, `ffiec_items` or `ffiec_schedules`. The lazy pivot takes
an explicit list of items to define the columns and their order. It uses
the first value per key by default. Check the key before pivoting if
the source might contain duplicates.

## Select schedules

```python
selected = ["RC", "RI", "POR"]
fp.ffiec_process(path, schedules=selected, data_dir="./pq")
subset = fp.ffiec_scan_pqs("ffiec_float", data_dir="./pq", schedules=selected)
```

The converter decompresses only the selected members, including all their
parts. It reads the entire compressed ZIP once to compute its hash. The
subset goes under `./pq/ffiec/subsets/por+rc+ri/` so it cannot replace a
complete quarter. Use the same selection when listing, scanning or
checking it. Names ignore case and order. Include `POR` for the bank roster.

The FFIEC collector submits a form and buffers the entire compressed ZIP.
It exposes no stable, seekable ZIP URL for the HTTP range technique used
by `dera_pq`. Schedule selection saves local processing and output space.
Downloads check the archive date, member names and CRCs before replacement.
A valid cached ZIP is reused offline. Use `force=True` to refresh it or
replace a broken cache entry. The site reports a product-wide update
date, so cache reuse can miss revisions to individual quarters.

## Inspect a local repository

These checks work offline with the base package. They leave files unchanged.

```python
print(fp.cached_ffiec("./raw"))
print(fp.local_ffiec_periods("./pq"))
report = fp.check_ffiec("2025-12-31", data_dir="./pq")
print(report["missing_tables"], report["unreadable_tables"])
print(fp.ffiec_file_metadata("./pq/ffiec/por_20251231.parquet"))
```

`cached_ffiec()` lists ZIPs and their sizes. A new download writes a
`.zip.dcf` receipt with the filename, form URL, byte count, SHA-256 hash
and UTC download time. The default inventory reads only names, sizes and
receipts. Pass `verify=True` to check the ZIP members, dates and CRCs and
compute `sha256` for each readable ZIP.

* `recorded` means the receipt and size match. `verified` also requires the
  ZIP hash to match `recorded_sha256`.
* A manual ZIP without a receipt stays `untracked` even after verification.
  A malformed receipt gives `invalid_receipt`. A size or hash difference
  gives `mismatch`.
* Zero-byte files show as `empty`. Verification flags damaged ZIPs as
  `unreadable`.

`local_ffiec_periods()` lists quarters with at least one requested table.
`check_ffiec()` also reports a completely absent quarter. Both read only
Parquet footers. By default they check all five typed tables, the schedule
index and the roster. Use `format="xbrl"` for the separate XBRL inventory
of either ZIPs or Parquet. Use `schedules=["RC", "RI"]` to inspect a TSV
subset directory or `tables=["por", "ffiec_float"]` to check specific
outputs within a directory.

`complete` means all requested footers are readable. Check `provenance`
separately. Files from the same conversion show as `consistent`. Older
files with no source metadata show as `unknown`. Mixed builds or invalid
metadata give `inconsistent`, and missing or unreadable files give
`incomplete`. Only consistent sets report a shared source and build time.
Use `ffiec_check_pq_keys()` to check the data rows.

Each new quarterly Parquet footer records the input ZIP name, size and
SHA-256 hash, quarter, format, table, schedule selection, package version
and UTC conversion time. TSV files also record the hash of the item
typing schema. XBRL files record the namespace prefix. Conversion adds
the download time and URL only when the ZIP matches its receipt. The
saved processing log lists its sources as JSON under `ffiec_sources`.
The timestamps describe local operations. Inventory makes no claim about
whether FFIEC has revised the data since download.

## Keep earlier files

Archiving is off by default. Enable it separately for download and
conversion, including `ffiec_process_xbrls()` for XBRL.

```python
path = fp.download_ffiec_file(
    "2025-12-31", raw_data_dir="./raw", force=True, archive=True
)
fp.ffiec_process(path, data_dir="./pq", archive=True)
```

Before replacement, the package copies the old files into a new
`archive/<UTC timestamp>-<unique id>/` under the directory that holds
them. A changed ZIP and its previous receipt stay together. A cache
hit or a forced download of identical bytes creates no snapshot. In
the latter case only the receipt is renewed.

Every reconversion with archiving enabled preserves the quarterly files
it replaces, even for the same input. A replaced processing log gets a
separate snapshot. The original names are preserved. Normal scans skip
these folders. To inspect an archived full quarter, pass the snapshot
directory as `data_dir` with `schema=None` to `check_ffiec()`.

The package stages and checks the new files before replacing any of
them. It serializes writers per directory and rolls back replacements
on installation errors. Each file is replaced individually, so a
concurrent reader can briefly see a mixture of builds.

## Command line

Run the following in an environment with the package installed. In the
checkout, prefix each command with `uv run --locked --extra download`.

```sh
export RAW_DATA_DIR="$PWD/raw"
export DATA_DIR="$PWD/pq"
ffiec-pq available --json
ffiec-pq download 2025-12-31
ffiec-pq zips
ffiec-pq cached --verify
ffiec-pq convert "$RAW_DATA_DIR/ffiec/FFIEC CDR Call Bulk All Schedules 12312025.zip"
ffiec-pq inventory --json
ffiec-pq periods --json
ffiec-pq check-period 2025-12-31
ffiec-pq metadata "$DATA_DIR/ffiec/por_20251231.parquet"
ffiec-pq check por IDRSSD date
ffiec-pq convert --all --schedule RC --schedule RI --archive
ffiec-pq periods --schedule RC --schedule RI --table ffiec_float
```

`python -m ffiec_pq` accepts the same commands. Use `--json` on any
command. A failed key check exits with status 1. So does `check-period`
when files are missing, unreadable or have inconsistent provenance.
Complete legacy quarters with unknown provenance pass. Use `--archive`
on `download` or `convert` to preserve previous files. Use `--all` to
process every local ZIP of the chosen format.

For XBRL, pass `--format xbrl` to `download`, `zips`, `cached`, `convert`,
`periods` or `check-period`. To download and convert in Python, use

```python
xbrl = fp.download_ffiec_file(
    "2025-12-31", format="xbrl", raw_data_dir="./raw"
)
fp.ffiec_process_xbrls(xbrl, data_dir="./pq")
```

## Data and validation

* The five long tables are `ffiec_float`, `ffiec_int`, `ffiec_str`,
  `ffiec_date` and `ffiec_bool`. Each has the key `IDRSSD, date, item`
  and a typed `value`. Empty fields and `CONF` yield no fact. Literal
  `NA` survives in text. Unknown items produce a warning and use text.
* For FFIEC 031 Schedule RC-R, Part I, Python stores the leverage buffer
  standard (`RCFALE89`) and leverage buffer (`RCFALE90`) as proportions in
  `ffiec_float`. The June and September 2026 XBRL filings report both
  in pure units. For example, `2.8921%` becomes `0.028921`.
* `ffiec_schedules` maps each item to its list of schedules by date.
  `por` keeps identifier strings and stores submission times in UTC.
  The two item dictionaries are copied from the package if missing.
  `xbrl` preserves fact text and context information independently.
* The TSV converter reads headers to locate shared items. It processes
  at most 2,048 logical bank rows per batch and writes directly to Parquet.
  It retains bank keys per member, shared facts for deduplication, and
  one roster at a time. XBRL uses one filing at a time and batches
  of 65,536 facts.
* Conflicting facts, duplicate bank identifiers within a member, missing
  parts and unrepairable records stop conversion. The converter stages each
  quarter before replacing files individually. A failed parse leaves
  the previous quarter intact. Earlier successful quarters remain written.
* The log records repaired newlines, tabs and invalid dates. As in R,
  surplus tabs are assigned to the last text field. This is ambiguous
  for the June 2004 RIE record for bank 490937. The log's `parquet`
  column names the persistent schedule index or roster. Python creates
  no temporary wide Parquet tables.
* Dates use the `YYYYMMDD` suffix in Parquet filenames and `MMDDYYYY`
  in ZIP filenames. Row order and Parquet compression can differ from R.

## Development

Run `uv run --locked python -m pytest` for the offline tests.
To compare fresh outputs from this checkout with R, install the R package
dependencies and `pkgload`, then run
`uv run --locked python scripts/compare-r.py "/path/to/FFIEC CDR Call Bulk All Schedules 03312001.zip"`
using a ZIP with its original FFIEC name. Supply additional ZIP paths to
check more quarters. The script compares schema, keys, exact values,
dictionaries and processing diagnostics in temporary directories.
The comparison is strict. With the current R schema it will flag the two
leverage buffer items in quarters from June 2026 that contain them. R
currently puts them in the text table.

Run `Rscript scripts/export-data.R` from `python/` to refresh the data
resources from `R/sysdata.rda` and `data/*.rda`. These are the objects
the R converter uses. The files in `inst/extdata` differ.

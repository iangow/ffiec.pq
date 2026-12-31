# ffiec_pq

Convert [FFIEC Call Report bulk files](https://cdr.ffiec.gov/public/pws/downloadbulkdata.aspx)
to the quarterly Parquet tables used by the [R package](https://github.com/iangow/ffiec.pq).
Read either package's output with Polars. All local operations work offline.

## Install

Use Python 3.12 or later. For downloads, conversion and queries, run

```sh
python -m pip install 'ffiec-pq[download]'
ffiec-pq doctor
```

For offline use, install `ffiec-pq` without the `download` extra.
The [getting started guide](https://iangow.github.io/ffiec.pq/getting-started.html)
shows how to build and query one quarter of Call Reports.

### From a source checkout

From the repository root, run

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

## Set up a repository

In a console or notebook, run `fp.configure()` to enter just the missing
directories. Press Enter to use the suggested paths. Confirm with `y` or
`yes` to save the settings in the current directory's `.env` file. Keep
this file out of Git. For a script, supply the paths directly.

```python
import ffiec_pq as fp

fp.configure(raw_data_dir="./raw", data_dir="./pq")
print(fp.doctor())
```

Directly supplied settings last for the session. Use `save=True` to request
the save prompt. `fp.reset_config()` clears session overrides and leaves
saved settings intact. No data directories are created by these calls.

Function arguments override session settings, then the nearest `.env` in
the working directory or its parents, then process environment variables.
Use `PYTHON_DOTENV_DISABLED=1` to ignore project files. The CLI uses the
same saved settings. Run `ffiec-pq doctor` or `ffiec-pq doctor --json`
to check paths and download support offline. Use `update --dry-run` to
check for new data online.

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

## Update a repository

Start with a preview. Set `RAW_DATA_DIR` and `DATA_DIR` or pass the two
parents explicitly. Online updates use the optional `download` extra.

```python
import ffiec_pq as fp

dirs = dict(raw_data_dir="./raw", data_dir="./pq")
print(fp.update_ffiec(**dirs, dry_run=True))
```

A dry run reads the FFIEC listing and local files without downloading
ZIPs or writing to either repository. The result has one row per quarter
requiring work, newest first. `reason` explains why the quarter was selected.
`download` and `rebuild` describe the planned actions. A null `rebuild`
means the decision depends on the contents of a fresh ZIP. An actual run
returns the actions taken. An empty frame means there was no work.

```python
updates = fp.update_ffiec(**dirs, quiet=False)
```

The default update fills gaps across the full listing and rechecks the
**latest 24 listed quarters** (six years) for revisions. On an empty
repository the first run can download the entire history. Use `periods`
to limit both downloads and conversions to specific quarter ends.

[FFIEC regenerates bulk data monthly](https://cdr.ffiec.gov/public/HelpFiles/WelcomeAdditionalInfo.htm)
to capture amendments. The [bulk form](https://cdr.ffiec.gov/public/pws/downloadbulkdata.aspx)
reports one **Call Updated** date for the product. Each ZIP receipt records
the date observed at download. The updater checks each receipt separately
so that a run interrupted partway through can resume.

* Inside the window, a newer product date, an unknown date, a missing
  ZIP or an invalid receipt triggers a download. A current receipt lets
  the updater check the compressed ZIP hash without decompressing it.
* Outside the window, complete quarters stay in place. Late amendments
  can fall outside six years. Use `refresh="all"` for a historical check
  or `refresh=0` to fill gaps and repair files only. Older gaps use valid
  local ZIPs when available.
* A missing, unreadable or inconsistent set of tables triggers a rebuild
  of the entire selected quarter. Complete legacy tables with unknown
  provenance get a baseline build when their quarter enters a refresh.
* For a complete build, matching ZIP hashes or matching hashes of the
  named, uncompressed data files allow Parquet reuse. A repacked ZIP can
  therefore replace the cache without rewriting Parquet. Each Parquet
  footer still describes the actual input used to build that file.

The updater archives replaced ZIPs, receipts and Parquet files by default.
Pass `archive=False` to opt out. It processes one quarter at a time and
leaves the aggregate processing log alone. If conversion fails after a
successful download, retry the same update to reuse the checked ZIP.
Previously completed quarters remain available.

```python
# Check two specific quarters, even outside the normal rolling window.
fp.update_ffiec(**dirs, periods=["2019-03-31", "2019-06-30"], refresh="all")

# Fetch a ZIP regardless of its receipt. Rebuild only if needed.
fp.update_ffiec(**dirs, periods="2025-12-31", force_download=True)

# Rebuild from the local cache after changing conversion code.
fp.update_ffiec(**dirs, periods="2025-12-31", offline=True, force_rebuild=True)
```

`offline=True` discovers quarters from local ZIPs and works without the
download extra. It repairs incomplete quarters and compares known builds
with the cached data. Use `force_rebuild=True` to replace complete legacy
tables or rebuild unchanged data. Use `format="xbrl"` for a separate XBRL
update or `schedules=["RC", "RI"]` to maintain a TSV subset.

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
`.zip.dcf` receipt with the filename, form URL, byte count, SHA-256 hashes,
UTC download time and the product-wide Call Updated date when available.
The default inventory reads only names, sizes and receipts. Pass
`verify=True` to check the ZIP members, dates and CRCs and compute
`sha256` (ZIP) and `content_sha256` (data files) for each readable ZIP.

* `recorded` means the receipt and size match. `verified` also requires the
  ZIP hash to match `recorded_sha256` and any recorded content hash to match.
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
the download time, URL, content hash and Call Updated date when present
in a matching receipt. The saved processing log lists its sources as JSON
under `ffiec_sources`.
The timestamps describe local operations. Inventory makes no claim about
whether FFIEC has revised the data since download.

## Keep earlier files

Archiving is on by default for `update_ffiec()`. For standalone downloads
and conversions, enable it explicitly with `archive=True`. This also works
with `ffiec_process_xbrls()` for XBRL.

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
ffiec-pq update --dry-run
ffiec-pq update --period 2025-12-31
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

`ffiec-pq update` uses the same six-year default as Python. Use
`--refresh all` for all periods, `--refresh 0` for repairs and gaps,
or `--refresh N` for the latest N listed quarters. Repeat `--period` to
limit the work. The window always counts back from the latest listing.
Use `--no-archive` to disable snapshots, `--force-download` to fetch again
or `--offline --force-rebuild` to reconvert from the local cache.

For XBRL, pass `--format xbrl` to `update`, `download`, `zips`, `cached`,
`convert`, `periods` or `check-period`. To download and convert in Python, use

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
  column names the persistent schedule index or roster. Both packages
  stream the typed Parquet outputs without temporary wide tables.
* Dates use the `YYYYMMDD` suffix in Parquet filenames and `MMDDYYYY`
  in ZIP filenames. Row order and Parquet compression can differ from R.

## Development

Run `uv run --locked python -m pytest` for the offline tests.
To compare fresh outputs from this checkout with R, install the R package
dependencies, `pkgload` and `xml2`, then run
`uv run --locked python scripts/compare-r.py --fixture` for a small
offline regression test covering TSV and XBRL. To check a real TSV quarter, run
`uv run --locked python scripts/compare-r.py "/path/to/FFIEC CDR Call Bulk All Schedules 03312001.zip"`
using a ZIP with its original FFIEC name. Supply additional ZIP paths to
check more quarters. For XBRL, put `--xbrl` before the ZIP paths. The
script compares schemas, keys and exact values in temporary directories.
For TSV, it also checks the dictionaries and processing diagnostics.
It also checks that each package reads the other's provenance.
Both packages use the same item schema, including the two leverage buffer
items first reported in June 2026.

Run `Rscript scripts/export-data.R` from `python/` to refresh the data
resources from `R/sysdata.rda` and `data/*.rda`. These are the objects
the R converter uses. The files in `inst/extdata` differ.


# ffiec.pq

`ffiec.pq` provides tools for processing FFIEC Call Report bulk data
into Parquet files that can be analyzed from R, Python, DuckDB, and
other columnar data tools.

The R and Python packages can share a local repository. Keep raw FFIEC
bulk ZIPs in `RAW_DATA_DIR/ffiec` and Parquet files in `DATA_DIR/ffiec`.
Set these environment variables or supply the parent directories as
`raw_data_dir` and `data_dir`. Use `schema = NULL` to pass the
directories containing the files directly.

For the Python package and the `ffiec-pq` command, see the [Python
guide](python/README.md).

## Installation

``` r
install.packages("pak")
pak::pak("iangow/ffiec.pq")
```

## Download and update from R

Only online operations need Python. Install `reticulate` and select a
Python environment containing `ffiec-data-collector`. For example, from
the root of this checkout you can use the environment created by the
[documentation build](scripts/README.md).

``` r
install.packages("reticulate")
reticulate::use_virtualenv("site/.venv", required = TRUE)
library(ffiec.pq)

available_ffiec() |> head()
path <- download_ffiec_file("2026-09-30")
```

Alternatively, in a fresh session using a managed Python environment,
declare `reticulate::py_require("ffiec-data-collector>=2.0.0rc2,<3")`
before the first online call. The Python package `ffiec-pq` is optional.

`download_ffiec_file()` reuses a valid ZIP offline. Use `force = TRUE`
to replace it and `archive = TRUE` to retain the previous copy. For
quarterly maintenance, start with a preview. An empty repository can
require downloading the full history.

``` r
update_ffiec(dry_run = TRUE)
update_ffiec(periods = "2026-09-30", quiet = FALSE)
update_ffiec()                         # Fill gaps and check recent quarters
```

The updater fills gaps throughout the history and checks the **latest 24
listed quarters** for revisions. It uses each ZIP’s receipt and the
product-wide Call Updated date. A newer or unknown date triggers a
download inside the window. Matching ZIP or content hashes let R reuse
the existing Parquet files even when FFIEC repacks an archive.

The result has one row per quarter requiring work. An empty result means
the repository is current under the selected policy. During a preview,
`NA` in `rebuild` means the decision depends on a fresh download. The
preview contacts FFIEC for the listing and leaves both repositories
unchanged.

Updates default to `archive = TRUE`. A changed ZIP and its receipt are
archived together. An identical download renews only the receipt. Each
quarter is processed separately so you can rerun an interrupted update.

``` r
update_ffiec(refresh = 0)               # Gaps and repairs only
update_ffiec(refresh = "all")           # Check every quarter for revisions
update_ffiec(offline = TRUE)            # Use only cached ZIPs, no Python
update_ffiec(offline = TRUE, force_rebuild = TRUE)
update_ffiec(schedules = c("RC", "RI"), dry_run = TRUE)
update_ffiec(format = "xbrl", dry_run = TRUE)
```

## Inspect the repository

These functions work offline. They skip archived files and leave the
repository unchanged.

``` r
library(ffiec.pq)

cached_ffiec()                   # ZIP sizes and download receipts
cached_ffiec(verify = TRUE)      # Also read and verify each ZIP
local_ffiec_periods()            # One row per quarter with Parquet files
check_ffiec("2026-09-30")        # Also reports a wholly missing quarter
check_ffiec("2026-09-30", format = "xbrl")
```

A complete TSV quarter has readable Parquet footers for the five typed
tables, the schedule index and the roster. A complete quarter can still
have unknown provenance (older files) or inconsistent provenance (mixed
builds). Use `ffiec_file_metadata(path)` to inspect one footer and
`ffiec_check_pq_keys()` to check the data keys.

## Process local ZIPs

Make the ZIPs available locally before processing. Empty files,
including some online-only placeholders, stop conversion. Pass
`zipfiles` to process specific quarters or omit it to process all
matching ZIPs.

``` r
results <- ffiec_process(archive = TRUE)
```

For TSV data, R reads one schedule at a time, joins its parts by bank ID
and writes nonmissing values directly to the five typed Parquet files.
It checks overlapping items across schedules and stops if values
conflict. For XBRL, R reads one filing at a time using `xml2`. Both
converters write batches of up to 65,536 rows per Parquet row group.
With `use_multicore = TRUE`, each worker processes a separate quarter.
See the [conversion
benchmarks](https://github.com/iangow/ffiec.pq/blob/main/data-raw/benchmark-conversion.md)
for timings and peak memory use in R and Python.

Both `ffiec_process()` and `ffiec_process_xbrls()` stage and validate
each quarter before replacing files individually. If installation fails,
R restores the previous files for that quarter. Earlier completed
quarters remain in place. Set `archive = TRUE` to keep the old files in
timestamped folders under `archive/`. The default is `FALSE`.

The quarterly files record the source ZIP and its hashes, conversion
time and package version. A matching download receipt supplies the
download time. The processing log’s `parquet` column points to the
schedule index or roster. The item dictionaries and optional log are
installed separately after the quarters finish.

## Select schedules

Use `schedules` to process part of a local All Schedules ZIP. This
example selects the balance sheet (RC), income statement (RI) and bank
roster (POR) for a single quarter.

``` r
zips <- ffiec_list_zips()
path <- zips$zipfile[zips$date == as.Date("2026-09-30")]
selected <- c("RC", "RI", "POR")

ffiec_process(path, schedules = selected, archive = TRUE)
ffiec_list_pqs(schedules = selected)
check_ffiec("2026-09-30", schedules = selected)
```

R and Python use the same directory, here
`DATA_DIR/ffiec/subsets/por+rc+ri/`. Names ignore case, order and
duplicates. Each selection has its own tables, log and archive. Omit
`schedules` for full quarters. Supply `"POR"` alone to write just the
roster, or omit it from a selection to skip the roster.

R hashes the compressed ZIP and decompresses only the selected members.
It includes every part of each requested schedule and stops if a
schedule or part is missing. For a subset, the hash of the full
uncompressed data comes from a matching ZIP receipt when available.

## Read Parquet data

To query the Parquet files lazily, install the optional `duckdb` package
with `install.packages("duckdb")`. Conversion itself uses Arrow.

``` r
library(DBI)
library(dplyr)
library(duckdb)

db <- dbConnect(duckdb::duckdb())

por <- ffiec_scan_pqs(db, "por")
por |>
  count(date) |>
  arrange(desc(date)) |>
  collect()

# The output table is ffiec_float. The input schedules identify the subset.
facts <- ffiec_scan_pqs(db, "ffiec_float", schedules = selected)
facts |> count(item) |> collect()
dbDisconnect(db)
```

## Documentation

The [package website](https://iangow.github.io/ffiec.pq/) includes
guides to curating Call Reports and using the data with R and Python. To
preview the joint Quarto site locally, follow the [build
instructions](scripts/README.md).

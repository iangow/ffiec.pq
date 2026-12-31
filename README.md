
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

## Inspect the repository

These functions work offline. They skip archived files and leave the
repository unchanged.

``` r
library(ffiec.pq)

cached_ffiec()                   # ZIP sizes and Python download receipts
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

Read the resulting Parquet data lazily through DuckDB.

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

See the package website article “Data curation: the case of Call
Reports” for a longer discussion of obtaining, processing, and using the
data.

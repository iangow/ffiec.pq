# Converting a quarter of Call Reports

These measurements use the September 2026 All Schedules and XBRL ZIPs
(Call Updated 2026-12-15). Each row reports the median of three runs in
fresh processes, one at a time, on the same arm64 Mac. Times include
startup, loading the package, finding and validating a local ZIP, writing
Parquet files in an empty directory and checking the resulting inventory.
They exclude downloads. Peak RSS is the maximum resident set size of the
process. The last column sums the sizes of the Parquet files.

| Input | Converter | Elapsed (s) | Peak RSS (MiB) | Parquet (MiB) |
|---|---|---:|---:|---:|
| TSV | R at `7593dce` | 16.23 | 1,006 | 19.13 |
| TSV | R streaming | 3.20 | 539 | 11.27 |
| TSV | Python | 1.24 | 220 | 8.66 |
| XBRL | R at `7593dce` | 92.81 | 780 | 13.00 |
| XBRL | R streaming | 10.27 | 428 | 10.58 |
| XBRL | Python | 7.19 | 170 | 10.77 |

For TSV, reading the schemas of temporary wide Parquet files accounted for
about half the time in a profile of the earlier R converter. R now reads
each schedule, joins its parts and sends the reported values directly to
the five typed writers. It retains facts for overlapping items so it can
detect conflicting reports by the same bank.

For XBRL, R uses the local ZIP directory to locate compressed filings,
parses one filing at a time and reads attributes for all its facts together.
Both converters use Zstandard compression for the streamed tables and
write up to 65,536 rows per row group. The measurements apply to one
quarter with one worker. Larger schedules, larger filings and concurrent
quarters can increase memory use.

All three converters produced the same schemas and values for the seven
quarterly TSV tables, both dictionaries and all 3,268,376 XBRL facts from
4,268 filings. The comparison used keys for TSV tables and document order
for XBRL. Source hashes and download times matched across R versions.

A separate comparison of the streaming R and Python converters covered
all 24 quarters from December 2020 through September 2026. All 102,072,148
rows in the five typed TSV tables matched exactly after sorting by bank,
date and item. Schedule indexes, rosters, dictionaries and processing
logs also matched.

## Repeating the measurements

The runs used macOS 27.4, R 4.6.1, arrow 25.0.1, xml2 1.6.0, zip 3.0.2,
duckdb 1.5.6, Python 3.13.11, PyArrow 27.0.0 and Polars 2.2.0. The Python
converter was the one at `7593dce`. To identify the inputs after subsequent
FFIEC revisions, the receipts recorded these content hashes.

| ZIP | Content-SHA256 |
|---|---|
| All Schedules | `966470cdca73ca12559d70b18184e87a777c842c6f13672949144739a4437c89` |
| XBRL | `84fc8987f3db3af1ac0f72d7c28e9de928cd13f0a98e5a65513443aff97fdd78` |

Run the following from the repository root with the R dependencies,
`pkgload`, `tidyr`, `xml2` and the Python development environment installed.
The commands copy existing ZIPs from `$RAW_DATA_DIR/ffiec` and download
missing ZIPs to the temporary directory. Downloads require the Python
`download` extra and can return updated data. Timing uses macOS
`/usr/bin/time -l`. Take the median of the three
`real` times and of the three maximum resident set sizes (bytes divided
by 1,048,576) for each combination.

```sh
set -eu
repo=$PWD
bench=$(mktemp -d)
echo "$bench"
mkdir "$bench/raw" "$bench/base"
git archive 7593dce | tar -x -C "$bench/base"
for product in "All Schedules" XBRL; do
  file="${RAW_DATA_DIR:-$bench}/ffiec/FFIEC CDR Call Bulk $product 09302026.zip"
  if [ -s "$file" ]; then
    cp "$file" "$bench/raw/"
    if [ -s "$file.dcf" ]; then cp "$file.dcf" "$bench/raw/"; fi
  fi
done
cd "$bench"
"$repo/python/.venv/bin/python" - <<'PY'
import ffiec_pq as fp

for kind in ("tsv", "xbrl"):
    fp.download_ffiec_file("2026-09-30", raw_data_dir="raw", schema=None,
                           format=kind)
PY
cat > run.R <<'RS'
args <- commandArgs(trailingOnly = TRUE)
pkgload::load_all(args[1], quiet = TRUE)
kind <- args[2]
zip <- ffiec_list_zips("raw", schema = NULL, type = kind)$zipfile
stopifnot(length(zip) == 1L)
convert <- switch(kind, xbrl = ffiec_process_xbrls, tsv = ffiec_process)
print(system.time(log <- convert(zip, data_dir = args[3], schema = NULL)))
print(local_ffiec_periods(args[3], schema = NULL, format = kind)[
  c("date", "complete", "n_tables", "provenance")])
RS
cat > run.py <<'PY'
import sys
import ffiec_pq as fp

_, kind, dest = sys.argv
files = fp.ffiec_list_zips("raw", schema=None, type=kind)["zipfile"].to_list()
assert len(files) == 1
convert = fp.ffiec_process if kind == "tsv" else fp.ffiec_process_xbrls
convert(files, data_dir=dest, schema=None)
print(fp.local_ffiec_periods(dest, schema=None, format=kind).select(
    "date", "n_tables", "complete", "provenance"))
PY
for i in 1 2 3; do
  for kind in tsv xbrl; do
    /usr/bin/time -l Rscript --vanilla run.R base "$kind" "base-$kind-$i"
    /usr/bin/time -l Rscript --vanilla run.R "$repo" "$kind" "r-$kind-$i"
    /usr/bin/time -l "$repo/python/.venv/bin/python" run.py "$kind" "py-$kind-$i"
  done
done
cd "$repo"
```

To compare the current R and Python outputs separately from timing, run
the repository's parity checks on the same ZIPs.

```sh
python/.venv/bin/python python/scripts/compare-r.py "$bench/raw/"*Schedules*.zip
python/.venv/bin/python python/scripts/compare-r.py --xbrl "$bench/raw/"*XBRL*.zip
```

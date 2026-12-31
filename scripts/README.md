# Building the Call Reports documentation

From the repository root run

```sh
Rscript scripts/build-site.R
python3 -m http.server 8000 --bind 127.0.0.1 --directory site/_site
```

Open [the local preview](http://127.0.0.1:8000/) to try the search and language tabs.
The build has no publication step. It leaves the previous pkgdown output in
`docs/` alone.

## Requirements

- Install Quarto, uv, Git LFS, R, the package imports and the R packages
  `pkgdown` (2.2 or later), `yaml`, `knitr`, `rmarkdown`, `reticulate`,
  `duckdb`, `tidyr` and `ggplot2`. Run `git lfs pull` if the Parquet
  resources in the checkout are still pointer files.
- Set `RAW_DATA_DIR` to the parent of `ffiec/`. Keep the five All Schedules
  ZIPs from September 2025 through September 2026 locally available.
  Original filenames are required. Receipts are optional.
- To populate a new cache, first install the Python package with its
  download extra (see the [Python guide](../python/README.md)). From
  `python/`, with `RAW_DATA_DIR` set in your shell, run

```sh
for day in 2025-09-30 2025-12-31 2026-03-31 2026-06-30 2026-09-30; do
  uv run --locked --extra download ffiec-pq download "$day"
  sleep 5
done
```

## What runs

The build installs this R checkout in a temporary library and syncs
`site/.venv` from the top-level `uv.lock`. The environment includes
the Python package in `python/`. Only dependency setup may need network
access. Examples use copies of the ZIPs in a temporary repository. They
do not fetch FFIEC data, write to your cache or read your live Parquet files.

R creates a full September 2026 quarter. Python creates the five RC and
POR subsets. Each package checks that it can reuse the other's output.
The guide examples run against those files. The build checks the bank
panels, monthly counts, rankings and plotted values across languages,
then checks local links and search entries. Numbers can change if the
FFIEC revises a quarter.

## Sources

Edit the home page, getting-started guide, navigation and styles in
`site/`. Edit the five articles in `vignettes/`. Their filenames preserve
the original pkgdown URLs. The build copies them to `site/articles/`.

The R manual comes from `man/` via pkgdown. The Python reference comes
from docstrings via quartodoc. Both use `scripts/calls.yml` for short
examples. The CLI page includes help generated from the argument parser.
Generated pages and `site/_site/` are ignored by Git.

The legacy `inst/pkgdown/build-site.R` entry point also invokes the joint
build. Publication is separate. The deployment script uses only a
previously rendered and checked site.

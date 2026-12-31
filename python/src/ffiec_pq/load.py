"""Query the long tables produced by either language."""

import polars as pl

from ._files import ffiec_list_pqs


def ffiec_scan_pqs(
    schedule: str, *, data_dir=None, schema="ffiec", schedules=None
) -> pl.LazyFrame:
    """Scan one table across dates, or a named metadata table, with Polars."""
    files = ffiec_list_pqs(data_dir, schema, True, schedules=schedules)
    paths = files.filter(pl.col("schedule") == schedule)["full_name"].to_list()
    if not paths:
        raise FileNotFoundError(f"No Parquet files found for {schedule!r}")
    return pl.concat(
        [pl.scan_parquet(p, glob=False) for p in paths], how="diagonal"
    )


def ffiec_pivot(
    data: pl.LazyFrame,
    items,
    *,
    id_cols=("IDRSSD", "date"),
    names_from="item",
    values_from="value",
    values_fn="first",
) -> pl.LazyFrame:
    """Keep the requested items and pivot lazily in the specified order."""
    items = [items] if isinstance(items, str) else list(items)
    if not items or len(set(items)) != len(items):
        raise ValueError("Supply one or more distinct items")
    return data.filter(pl.col(names_from).is_in(items)).pivot(
        on=names_from,
        on_columns=items,
        index=id_cols,
        values=values_from,
        aggregate_function=values_fn,
    )


def ffiec_check_pq_keys(schedule: str, cols, **kwargs) -> dict:
    """Return key diagnostics, with counts of nulls and duplicate groups."""
    if isinstance(cols, str):
        cols = [cols]
    if not cols:
        raise ValueError("Specify the key columns")
    keys = ffiec_scan_pqs(schedule, **kwargs).select(cols)
    counts = keys.null_count().collect().row(0, named=True)
    nulls = {key: n for key, n in counts.items() if n}
    duplicates = (
        keys.group_by(cols)
        .len()
        .filter(pl.col("len") > 1)
        .collect(engine="streaming")
    )
    return {
        "schedule": schedule,
        "ok": not nulls and duplicates.is_empty(),
        "null_violations": nulls,
        "pk_violations": duplicates,
    }

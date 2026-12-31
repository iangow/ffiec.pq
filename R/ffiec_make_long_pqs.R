# Empty prototypes preserve the public schema even for a sparse selection.
.value_types <- list(
  float = double(), int = integer(), str = character(),
  date = as.Date(character()), bool = logical()
)

.value_kind <- function(x) {
  if (inherits(x, "Date")) return("date")
  switch(typeof(x), double = "float", integer = "int", character = "str",
         logical = "bool", stop("Unsupported FFIEC value type: ", typeof(x)))
}

# Read each header once. The index includes items with no reported values
# and tells us which facts could occur in more than one schedule.
.schedule_plan <- function(zipfile, files, day) {
  files <- files |>
    dplyr::filter(!is.na(.data$schedule)) |>
    dplyr::arrange(.data$schedule, .data$part)
  files$cols <- lapply(files$file, function(member) {
    cols <- clean_cols(get_header_from_zip_tsv(zipfile, member))
    check_header(cols, member)
    cols
  })
  items <- lapply(files$cols, function(cols) cols[-1L])
  mapping <- split(rep(files$schedule, lengths(items)),
                   unlist(items, use.names = FALSE))
  if (!length(mapping)) stop("No schedule items for ", day)
  index <- tibble::tibble(
    item = names(mapping), schedule = unname(lapply(mapping, unique)), date = day
  )
  list(groups = split(files, files$schedule), index = index)
}

# IDRSSD is unique within a schedule after the multipart join. For an item
# shared across schedules, retain only the first nonmissing fact per bank.
.new_facts <- function(seen, item, ids, values) {
  old <- seen[[item]]
  if (is.null(old)) {
    seen[[item]] <- list(ids = ids, values = values)
    return(seq_along(ids))
  }
  pos <- match(ids, old$ids)
  overlap <- !is.na(pos)
  conflict <- which(overlap & values != old$values[pos])
  if (length(conflict)) {
    stop("Conflicting values across schedules for ", item,
         ", IDRSSD ", ids[conflict[1]])
  }
  keep <- which(!overlap)
  seen[[item]] <- list(ids = c(old$ids, ids[keep]),
                       values = c(old$values, values[keep]))
  keep
}

.append_schedule <- function(df, streams, shared, seen) {
  for (item in setdiff(names(df), c("IDRSSD", "date"))) {
    x <- df[[item]]
    rows <- which(!is.na(x))
    if (!length(rows)) next
    if (item %in% shared) {
      keep <- .new_facts(seen, item, df$IDRSSD[rows], x[rows])
      rows <- rows[keep]
      if (!length(rows)) next
    }
    facts <- tibble::new_tibble(list(
      IDRSSD = df$IDRSSD[rows], date = df$date[rows],
      item = rep(item, length(rows)), value = x[rows]
    ), nrow = length(rows))
    streams[[.value_kind(x)]]$append(facts)
  }
}

.write_schedules <- function(zipfile, source, stage) {
  day <- source$day
  suffix <- format(day, "_%Y%m%d.parquet")
  plan <- .schedule_plan(zipfile, source$files, day)
  shared <- plan$index$item[lengths(plan$index$schedule) > 1L]
  seen <- new.env(parent = emptyenv())
  streams <- list()
  on.exit(.close_streams(streams))
  for (kind in names(.value_types)) {
    table <- paste0("ffiec_", kind)
    prototype <- tibble::tibble(
      IDRSSD = integer(), date = as.Date(character()), item = character(),
      value = .value_types[[kind]]
    )
    path <- file.path(stage, paste0(table, suffix))
    meta <- c(source$meta, list(ffiec_table = table))
    streams[[kind]] <- .parquet_stream(path, prototype, meta)
  }

  name <- paste0("ffiec_schedules", suffix)
  logs <- lapply(plan$groups, function(parts) {
    schedule <- parts$schedule[1]
    df <- read_schedule_all_parts(zipfile, parts, ffiec_schema,
                                  default_xbrl_to_readr())
    if (!ffiec_get_ok(df)) {
      stop("Unresolved parsing problems in ", schedule, " for ", day)
    }
    .append_schedule(df, streams, shared, seen)
    tibble::tibble(
      type = "schedule", kind = schedule, date_raw = parts$date_raw[1], date = day,
      parquet = name, zipfile = basename(zipfile), n_parts = nrow(parts),
      repairs = list(ffiec_get_repairs(df)), ok = TRUE,
      inner_files = list(basename(parts$file))
    )
  })
  for (stream in streams) stream$flush()
  meta <- c(source$meta, list(ffiec_table = "ffiec_schedules"))
  .write_parquet(plan$index, file.path(stage, name), meta)
  dplyr::bind_rows(logs)
}

#' @keywords internal
#' @noRd
assert_no_dups <- function(conn, tbl, keys = c("IDRSSD", "date", "item")) {
  stopifnot(DBI::dbIsValid(conn), is.character(keys), length(keys) > 0L)

  x_sql <- dbplyr::sql_render(tbl)
  key_sql <- paste(keys, collapse = ", ")

  sql <- paste0(
    "SELECT COUNT(*) AS n_dupe_groups\n",
    "FROM (\n",
    "  SELECT ", key_sql, ", COUNT(*) AS n\n",
    "  FROM (", x_sql, ") AS x\n",
    "  GROUP BY ", key_sql, "\n",
    "  HAVING COUNT(*) > 1\n",
    ") AS d"
  )

  n_dupes <- DBI::dbGetQuery(conn, sql)$n_dupe_groups[[1]]

  if (n_dupes > 0) {
    stop(sprintf("Found %d duplicate key groups on {%s}", n_dupes, key_sql), call. = FALSE)
  }

  invisible(TRUE)
}

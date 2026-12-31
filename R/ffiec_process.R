## FFIEC processing ----

#' Combine multipart schedules by key
#'
#' Performs a full join across a list of data frames, coalescing overlapping
#' columns (beyond the join key) where present.
#'
#' @param dfs List of data frames to join.
#' @param key Join key column name. Default is \code{"IDRSSD"}.
#'
#' @return A data frame containing the combined columns/rows.
#' @keywords internal
#' @noRd
combine_call_parts <- function(dfs, key = "IDRSSD") {
  stopifnot(length(dfs) >= 1)

  for (part in dfs) {
    if (!key %in% names(part) || anyNA(part[[key]]) || anyDuplicated(part[[key]])) {
      stop("Missing or duplicate ", key, " in schedule part.")
    }
  }
  Reduce(function(x, y) {
    z <- dplyr::full_join(x, y, by = key, suffix = c("", ".y"))

    overlap <- intersect(names(x), names(y))
    overlap <- setdiff(overlap, key)

    for (nm in overlap) {
      y_nm <- paste0(nm, ".y")
      if (y_nm %in% names(z)) {
        if (any(z[[nm]] != z[[y_nm]], na.rm = TRUE)) {
          stop("Conflicting values in multipart schedule for ", nm)
        }
        z[[nm]] <- dplyr::coalesce(z[[nm]], z[[y_nm]])
        z[[y_nm]] <- NULL
      }
    }

    z
  }, dfs)
}

#' Read schedule files for a schedule/date and combine parts
#'
#' Reads one or more internal TSV files from a bulk zip, combines multipart
#' schedules by \code{IDRSSD}, appends a \code{date} column, and converts
#' percent-encoded pure item columns to numeric proportions when applicable.
#'
#' @param zipfile Path to the bulk FFIEC zip file.
#' @param files_tbl 1+ row tibble subset for a single schedule/date.
#' @param schema Arrow schema mapping with at least columns \code{name} and \code{type}.
#' @param xbrl_to_readr Named character vector mapping XBRL types to readr spec codes.
#'
#' @return A tibble of the combined schedule.
#' @keywords internal
#' @noRd
read_schedule_all_parts <- function(zipfile, files_tbl, schema, xbrl_to_readr) {
  dfs <- purrr::map(
    files_tbl$file,
    ~ read_call_from_zip(zipfile, .x, schema, xbrl_to_readr)
  )

  repairs <- ffiec_union_repairs(dfs)

  ok <- all(purrr::map_lgl(dfs, ffiec_get_ok))

  df <- combine_call_parts(dfs, key = "IDRSSD") |>
    dplyr::mutate(date = files_tbl$date[[1]])

  df <- fix_pure_percent_cols(df, schema)

  # Joining schedule parts can discard their diagnostics.
  df <- ffiec_set_repairs(df, repairs)
  attr(df, "ok") <- ok

  df
}

#' @keywords internal
#' @noRd
ffiec_get_repairs <- function(x) {
  r <- attr(x, "repairs", exact = TRUE)
  if (is.null(r)) character(0) else unique(as.character(r))
}

#' @keywords internal
#' @noRd
ffiec_union_repairs <- function(xs) {
  unique(unlist(lapply(xs, ffiec_get_repairs), use.names = FALSE))
}

#' @keywords internal
#' @noRd
ffiec_set_repairs <- function(x, repairs) {
  attr(x, "repairs") <- unique(as.character(repairs))
  x
}

# ---- INTERNAL: schedules ----

#' Process schedule files from a bulk zip into Parquet
#'
#' Reads selected schedules within a bulk zip, combines multipart schedules by
#' \code{IDRSSD}, fixes percent-encoded pure item columns, and writes one Parquet
#' file per schedule-date combination.
#'
#' @param zipfile Path to the bulk zip file.
#' @param inside_files Validated ZIP manifest.
#' @param schema Arrow schema mapping.
#' @param xbrl_to_readr XBRL-to-readr type mapping.
#' @param out_dir Output directory for Parquet files.
#' @param prefix Prefix to be appended to the beginning of parquet file names.
#'
#' @return A tibble with columns \code{schedule}, \code{date_raw}, \code{date},
#'   \code{parquet}, and \code{n_parts}.
#' @keywords internal
#' @noRd
process_zip_schedules <- function(zipfile, inside_files, schema,
                                  xbrl_to_readr, out_dir, prefix="") {
  dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)

  targets <- inside_files |>
    dplyr::filter(!is.na(.data$schedule)) |>
    dplyr::mutate(schedule = tolower(.data$schedule)) |>
    dplyr::arrange(.data$schedule, .data$date_raw, .data$part, .data$file)

  groups <- dplyr::group_split(targets, .data$schedule, .data$date_raw, .keep = TRUE)

  empty_results <- tibble::tibble(
    type        = character(),
    kind        = character(),
    date_raw    = character(),
    date        = as.Date(character()),
    parquet     = character(),
    zipfile     = character(),
    n_parts     = integer(),
    repairs     = list(),
    ok          = logical(),
    inner_files = list()
  )

  results <- purrr::map_dfr(groups, function(g) {
    schedule <- g$schedule[[1]]
    date_raw <- g$date_raw[[1]]
    date     <- g$date[[1]]

    # Part counts and contiguity have been checked by .zip_manifest().
    g <- dplyr::arrange(g, .data$part)
    n_parts <- nrow(g)

    # Read + combine parts (single group g)
    df <- read_schedule_all_parts(zipfile, g, schema, xbrl_to_readr)
    ok <- ffiec_get_ok(df)
    if (!ok) stop("Unresolved parsing problems in ", schedule, " for ", date)
    repairs <- ffiec_get_repairs(df)

    out_path <- file.path(out_dir, sprintf("%s%s_%s.parquet", prefix, schedule, date_raw))
    arrow::write_parquet(df, out_path)

    tibble::tibble(
      type        = "schedule",
      kind        = schedule,
      date_raw    = date_raw,
      date        = date,
      parquet     = out_path,
      zipfile     = basename(zipfile),
      n_parts     = n_parts,
      repairs     = list(repairs),
      ok          = ok,
      inner_files = list(basename(g$file))
    )
  })

  results <- dplyr::bind_rows(empty_results, results)

  list(
    out_dir = out_dir,
    files   = results
  )
}

# ---- POR helpers ----

#' Split a tab-delimited line into fields
#'
#' @param line A single character string.
#'
#' @return Character vector of fields.
#' @keywords internal
#' @noRd
split_tsv_line <- function(line) strsplit(line, "\t", fixed = TRUE)[[1]]

#' Process non-schedule POR files from a bulk zip into Parquet
#'
#' @param zipfile Path to the bulk zip file.
#' @param inside_files Validated ZIP manifest.
#' @param out_dir Output directory for Parquet files.
#' @param metadata Quarter source metadata.
#'
#' @return A tibble with \code{kind}, \code{date}, \code{date_raw}, \code{inner_file}, \code{parquet}.
#' @keywords internal
#' @noRd
process_zip_por <- function(zipfile, inside_files, out_dir, metadata) {
  dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)

  targets <- inside_files |>
    dplyr::filter(is.na(.data$schedule))

  if (nrow(targets) == 0) {
    return(tibble::tibble())
  }

  purrr::map_dfr(seq_len(nrow(targets)), function(i) {
    row <- targets[i, ]
    inner_file <- row$file[[1]]
    date <- row$date[[1]]
    date_raw <- row$date_raw[[1]]
    kind <- "por"

    df <- read_por_from_zip(zipfile, inner_file) |>
      dplyr::mutate(
        date = date,
        dplyr::across(
          dplyr::any_of(c(
            "financial_institution_zip_code",
            "fdic_certificate_number",
            "occ_charter_number",
            "ots_docket_number",
            "primary_aba_routing_number"
          )),
          parse_id_zero_na
        )
      )

    out_path <- file.path(
      out_dir,
      sprintf("%s_%s.parquet", kind, date_raw)
    )
    if (!"IDRSSD" %in% names(df) || anyNA(df$IDRSSD) || anyDuplicated(df$IDRSSD)) {
      stop("Missing or duplicate IDRSSD in POR.")
    }
    .write_parquet(df, out_path, c(metadata, list(ffiec_table = "por")))

    tibble::tibble(
      type        = "por",
      kind        = kind,
      date        = date,
      date_raw    = date_raw,
      parquet     = basename(out_path),
      zipfile     = basename(zipfile),
      n_parts     = 1L,
      repairs     = list(character(0)),
      inner_files = list(basename(inner_file))
    )
  })
}

#' @keywords internal
#' @noRd
resolve_dirs <- function(raw_data_dir, data_dir, schema, zipfiles, format, archive,
                         schedules = NULL) {
  if (!is.logical(archive) || length(archive) != 1L || is.na(archive)) {
    stop("archive must be TRUE or FALSE.")
  }
  out_dir <- resolve_out_dir(data_dir, schema, schedules = schedules)
  if (is.null(out_dir)) stop("Provide data_dir or set DATA_DIR.")
  if (is.null(zipfiles)) {
    zipfiles <- ffiec_list_zips(raw_data_dir, schema, type = format)$zipfile
  }
  list(out_dir = normalizePath(out_dir, mustWork = FALSE),
       zipfiles = .input_files(zipfiles, format))
}

resolve_in_dir <- function(raw_data_dir = NULL, schema = NULL,
                           prompt = interactive()) {
  base <- ffiec_raw_data_dir(raw_data_dir, prompt = prompt)

  if (is.null(base) || !nzchar(base)) return(NULL)
  if (is.null(schema)) base else file.path(base, schema)
}

#' @keywords internal
#' @noRd
resolve_out_dir <- function(data_dir = NULL, schema = NULL,
                            prompt = interactive(), schedules = NULL) {
  base <- ffiec_data_dir(data_dir, prompt = prompt)

  if (is.null(base) || !nzchar(base)) return(NULL)
  root <- if (is.null(schema)) base else file.path(base, schema)
  if (is.null(schedules)) return(root)
  file.path(root, "subsets", paste(schedules, collapse = "+"))
}

.write_schedules <- function(zipfile, source, stage, parallel_worker) {
  date_raw <- format(source$day, "%Y%m%d")
  sched <- process_zip_schedules(
    zipfile, source$files, ffiec_schema, default_xbrl_to_readr(),
    out_dir = file.path(stage, "wide")
  )$files

  db <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(db, shutdown = TRUE))
  if (parallel_worker) DBI::dbExecute(db, "SET THREADS = 1")
  for (dtype in names(arrow_types)) {
    make_long_pq(db, sched$parquet, dtype, stage, date_raw,
                 prefix = "ffiec_", metadata = source$meta)
  }
  make_schedule_pq(sched$parquet, stage, date_raw,
                   prefix = "ffiec_", metadata = source$meta)
  # The intermediate wide files disappear with the staging directory.
  sched$parquet <- paste0("ffiec_schedules_", date_raw, ".parquet")
  sched
}

process_ffiec_zip <- function(zipfile, out_dir, parallel_worker, archive, schedules) {
  source <- .source_info(zipfile, "tsv", schedules)
  stage <- .new_stage(out_dir)
  on.exit(unlink(stage, recursive = TRUE))
  sched <- por <- NULL
  if (any(!is.na(source$files$schedule))) {
    sched <- .write_schedules(zipfile, source, stage, parallel_worker)
  }
  if (anyNA(source$files$schedule)) {
    por <- process_zip_por(zipfile, source$files, stage, source$meta)
    por$ok <- TRUE
  }
  out <- dplyr::bind_rows(sched, por) |>
    dplyr::select(-"date_raw") |>
    dplyr::relocate(dplyr::all_of(c(
      "type", "kind", "date", "parquet", "zipfile", "n_parts", "repairs", "inner_files"
    ))) |>
    dplyr::arrange(.data$date, .data$type, .data$kind)
  .publish_quarter(stage, zipfile, source, archive)
  list(log = out, source = source$meta)
}

.map_quarters <- function(paths, fun, use_multicore, ...) {
  if (!isTRUE(use_multicore) || !requireNamespace("future", quietly = TRUE) ||
      !requireNamespace("furrr", quietly = TRUE)) {
    return(lapply(paths, fun, ...))
  }
  old_plan <- future::plan()
  on.exit(future::plan(old_plan))
  future::plan(future::multisession)
  furrr::future_map(paths, fun, ...)
}

#' Process FFIEC call report bulk data
#'
#' High-level convenience wrapper that processes FFIEC Call Report bulk
#' zip files into Parquet format, optionally creating item-level metadata.
#'
#' Input zip files may be supplied explicitly or discovered automatically
#' from a resolved raw data directory. Output Parquet files are written to
#' a resolved data directory.
#'
#' @param zipfiles Optional character vector of FFIEC bulk zip file paths.
#'   If \code{NULL}, zip files are discovered automatically from the resolved
#'   raw data directory.
#' @param raw_data_dir Optional parent directory containing FFIEC bulk zip
#'   files. If provided and \code{schema} is not \code{NULL}, files are
#'   expected under \code{file.path(raw_data_dir, schema)}. If \code{NULL},
#'   the environment variable \code{RAW_DATA_DIR} is used.
#' @param data_dir Optional parent directory for Parquet output. If provided
#'   and \code{schema} is not \code{NULL}, files are written under
#'   \code{file.path(data_dir, schema)}. If \code{NULL}, the environment
#'   variable \code{DATA_DIR} is used.
#' @param schema Schema name used to resolve input and output directories
#'   (default \code{"ffiec"}). If \code{NULL}, directories are resolved
#'   directly without appending a schema subdirectory.
#' @param create_item_pqs Logical; if \code{TRUE}, create or update FFIEC
#'   item metadata Parquet files as part of processing.
#' @param keep_process_data Logical; whether to write the processing log
#'   returned by \code{ffiec_process()} to
#'   \code{"ffiec_process_data.parquet"} in the resolved output directory.
#'   If \code{NULL}, defaults to \code{TRUE} when \code{zipfiles} is
#'   \code{NULL} and \code{FALSE} when \code{zipfiles} is supplied.
#' @param use_multicore Process quarters in parallel when the optional
#'   packages \pkg{future} and \pkg{furrr} are installed.
#' @param archive Save replaced files in timestamped subdirectories of
#'   \code{archive/}. Defaults to \code{FALSE} for standalone conversions.
#' @param schedules Optional character vector of TSV schedules. For example,
#'   \code{c("RC", "RI", "POR")} includes every part of RC and RI plus the
#'   roster. Use \code{"POR"} for the roster alone. The default \code{NULL}
#'   processes all schedules and the roster.
#' @details Selections are case-insensitive and ignore order and duplicates.
#'   They go into a separate directory such as \code{subsets/por+rc+ri/}.
#'   Use the same selection when listing, scanning or checking these files.
#'   Missing schedules or incomplete selected parts stop conversion.
#'   Only selected members are decompressed. The entire ZIP is still hashed.
#'   For subsets the full content hash is included only when recorded in a
#'   matching download receipt.
#'
#'   Each quarter is staged and checked before replacing its files.
#'   A failed installation rolls back that quarter. Earlier completed
#'   quarters remain available. The log names the schedule index or roster.
#'   See \code{\link{ffiec_file_metadata}} for provenance.
#'
#' @return A tibble describing written Parquet files.
#' @export
ffiec_process <- function(zipfiles = NULL,
                          raw_data_dir = NULL, data_dir = NULL,
                          schema = "ffiec",
                          create_item_pqs = TRUE,
                          keep_process_data = NULL,
                          use_multicore = FALSE,
                          archive = FALSE,
                          schedules = NULL) {
  schedules <- .normalize_schedules(schedules)
  dirs <- resolve_dirs(raw_data_dir, data_dir, schema, zipfiles, "tsv",
                       archive, schedules)
  out_dir <- dirs$out_dir
  if (is.null(keep_process_data)) keep_process_data <- is.null(zipfiles)
  results <- .map_quarters(
    dirs$zipfiles, process_ffiec_zip, use_multicore, out_dir = out_dir,
    parallel_worker = isTRUE(use_multicore), archive = archive, schedules = schedules
  )
  out <- dplyr::bind_rows(lapply(results, "[[", "log"))
  if (isTRUE(create_item_pqs) || isTRUE(keep_process_data)) {
    .publish_extras(out_dir, isTRUE(create_item_pqs),
                    if (isTRUE(keep_process_data)) out,
                    lapply(results, "[[", "source"), archive)
  }
  attr(out, "out_dir") <- out_dir
  out
}

#' List generated FFIEC Parquet files
#'
#' Lists Parquet files produced by \code{ffiec_process()} and returns their
#' filenames, full paths, and inferred FFIEC schedule identifiers.
#'
#' @param data_dir Optional parent directory for Parquet output. If provided
#'   and \code{schema} is not \code{NULL}, files are written under
#'   \code{file.path(data_dir, schema)}. If \code{NULL}, the environment
#'   variable \code{DATA_DIR} is used.
#' @param schema Character scalar identifying the schema subdirectory
#'   (default \code{"ffiec"}). Set to \code{NULL} to use the resolved
#'   directory directly without appending a schema subdirectory.
#' @param all_files Logical; if \code{TRUE}, return all Parquet files in the
#'   resolved directory. If \code{FALSE} (default), only files with names
#'   ending in \code{_YYYYMMDD.parquet} are returned.
#' @param schedules Optional selection passed to \code{\link{ffiec_process}}.
#'   Omit to list files from the full repository.
#'
#' @return A tibble with one row per Parquet file and columns:
#' \describe{
#'   \item{base_name}{File name without directory.}
#'   \item{full_name}{Full path to the Parquet file.}
#'   \item{schedule}{Inferred FFIEC schedule identifier extracted from the file name.}
#' }
#'
#' @examples
#' \dontrun{
#' # List FFIEC Parquet files using DATA_DIR/ffiec
#' ffiec_list_pqs()
#'
#' # List files from an explicit directory (no schema subdir)
#' ffiec_list_pqs(data_dir = "/data/parquet/ffiec", schema = NULL)
#' }
#'
#' @export
ffiec_list_pqs <- function(data_dir = NULL,
                           schema = "ffiec",
                           all_files = FALSE,
                           schedules = NULL) {

  schedules <- .normalize_schedules(schedules)
  out_dir <- resolve_out_dir(data_dir, schema, schedules = schedules)
  if (is.null(out_dir)) {
    stop("Provide `data_dir` or set DATA_DIR.", call. = FALSE)
  }

  out_dir <- normalizePath(out_dir, mustWork = FALSE)

  pattern <- if (isTRUE(all_files)) {
    "\\.parquet$"
  } else {
    "_\\d{8}\\.parquet$"
  }

  res <- list.files(
    out_dir,
    pattern = pattern,
    full.names = TRUE
  )

  base_name <- basename(res)

  tibble::tibble(
    base_name = base_name,
    full_name = res,
    schedule  = extract_schedule(base_name)
  )
}

#' @keywords internal
#' @noRd
extract_schedule <- function(files, prefix = "") {
  x <- basename(files)

  # lop off the prefix using fixed matching (NOT regex)
  x <- sub(paste0("^", prefix), "", x, fixed = TRUE)

  # now the filename is: schedule_YYYYMMDD.parquet
  sub("_\\d{8}\\.parquet$", "", x)
}

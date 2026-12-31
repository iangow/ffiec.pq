.cached_row <- function(path, day, format, verify) {
  f <- .read_receipt(path)
  size <- file.size(path)
  hash <- content <- NA_character_
  status <- if (size == 0) {
    "empty"
  } else if (is.null(f)) {
    if (file.exists(paste0(path, ".dcf"))) "invalid_receipt" else "untracked"
  } else if (f[["Size-Bytes"]] != sprintf("%.0f", size)) {
    "mismatch"
  } else {
    "recorded"
  }
  if (isTRUE(verify) && size > 0) {
    hashes <- tryCatch({
      before <- .file_hash(path)
      members <- .zip_manifest(path, day, format)
      data_hash <- .content_hash(path, members)
      if (.file_hash(path) != before) stop("ZIP changed during inspection.")
      list(zip = before, data = data_hash)
    }, error = function(e) NULL, warning = function(w) NULL)
    if (is.null(hashes)) {
      status <- "unreadable"
    } else {
      hash <- hashes$zip
      content <- hashes$data
      if (status == "recorded") {
        status <- if (.receipt_matches(f, sprintf("%.0f", size), hash, content)) {
          "verified"
        } else "mismatch"
      }
    }
  }
  trusted <- status %in% c("recorded", "verified")
  tibble::tibble(
    date = day, format = format, file = basename(path), zipfile = path,
    size_bytes = size, status = status,
    call_updated = as.Date(if (trusted) f[["Call-Updated"]] %||% NA_character_ else NA_character_),
    downloaded_at_utc = if (trusted) f[["Downloaded-At-UTC"]] else NA_character_,
    recorded_sha256 = f$SHA256 %||% NA_character_, sha256 = hash,
    content_sha256 = content
  )
}

`%||%` <- function(x, y) if (is.null(x)) y else x

#' Inspect cached FFIEC ZIPs and download receipts
#'
#' The default inventory reads filenames, sizes and adjacent .zip.dcf receipts.
#' It never writes files or contacts FFIEC. Archived ZIPs are excluded.
#'
#' @param raw_data_dir Parent of the ZIP directory. Defaults to RAW_DATA_DIR.
#' @param schema Directory name. Use \code{NULL} for a direct path.
#' @param format Either \code{"tsv"} or \code{"xbrl"}.
#' @param verify Also validate members, dates and CRCs, and compute ZIP and
#'   uncompressed data hashes. This reads the entire archive.
#' @return A tibble in date order with paths, byte counts, receipt dates,
#'   recorded and computed hashes and status. A receipt can be recorded,
#'   verified, invalid_receipt or mismatch. A file can also be untracked,
#'   empty or unreadable. A valid manual ZIP stays untracked.
#' @export
cached_ffiec <- function(raw_data_dir = NULL, schema = "ffiec",
                         format = "tsv", verify = FALSE) {
  root <- resolve_in_dir(raw_data_dir, schema, prompt = FALSE)
  if (is.null(root)) stop("Provide raw_data_dir or set RAW_DATA_DIR.")
  files <- ffiec_list_zips(root, schema = NULL, type = format)
  empty <- tibble::tibble(
    date = as.Date(character()), format = character(), file = character(),
    zipfile = character(), size_bytes = numeric(), status = character(),
    call_updated = as.Date(character()), downloaded_at_utc = character(),
    recorded_sha256 = character(), sha256 = character(), content_sha256 = character()
  )
  rows <- lapply(seq_len(nrow(files)), function(i) {
    .cached_row(files$zipfile[i], files$date[i], format, verify)
  })
  dplyr::bind_rows(empty, rows)
}

.quarter_tables <- function(format, schedules = NULL) {
  if (format == "xbrl") {
    if (length(schedules)) stop("Schedules apply only to TSV data.")
    return("xbrl")
  }
  if (format != "tsv") stop("Expected 'tsv' or 'xbrl'.")
  if (identical(schedules, "por")) return("por")
  c(paste0("ffiec_", names(arrow_types)), "ffiec_schedules",
    if (!length(schedules) || "por" %in% schedules) "por")
}

.period_source <- function(meta, tables, day, format, scope) {
  if (!any(lengths(meta))) return(list(provenance = "unknown"))
  bad <- list(provenance = "inconsistent")
  first <- meta[[1]]
  source <- first$ffiec_source_file
  when <- tryCatch(.zip_period(source, format), error = function(e) NULL)
  if (!identical(when, day) || !identical(source, basename(source)) ||
      !identical(first$ffiec_format, format) ||
      !identical(first$ffiec_period, as.character(day)) ||
      !identical(first$ffiec_schedules, scope) ||
      !.valid_digest(first$ffiec_source_sha256) ||
      !isTRUE(grepl("^[1-9][0-9]*$", first$ffiec_source_bytes)) ||
      !nzchar(first$ffiec_pq_version %||% "") ||
      !.valid_utc(first$converted_at_utc)) return(bad)
  if (format == "tsv" && !.valid_digest(first$ffiec_schema_sha256)) return(bad)
  if (format == "xbrl" && is.null(first$ffiec_ns_prefix)) return(bad)
  if (!is.null(first$ffiec_call_updated) && !.valid_day(first$ffiec_call_updated)) return(bad)
  if (!is.null(first$ffiec_content_sha256) &&
      !.valid_digest(first$ffiec_content_sha256)) return(bad)
  if (!is.null(first$downloaded_at_utc) || !is.null(first$ffiec_source_url)) {
    if (!identical(first$ffiec_source_url, .ffiec_url) ||
        !.valid_utc(first$downloaded_at_utc)) return(bad)
  }
  for (i in seq_along(meta)) {
    expected <- first
    expected$ffiec_table <- tables[i]
    if (!setequal(names(meta[[i]]), names(expected)) ||
        !identical(meta[[i]][names(expected)], expected)) return(bad)
  }
  list(
    provenance = "consistent", file = source, sha256 = first$ffiec_source_sha256,
    content_sha256 = first$ffiec_content_sha256,
    call_updated = first$ffiec_call_updated,
    downloaded_at_utc = first$downloaded_at_utc,
    converted_at_utc = first$converted_at_utc,
    ffiec_pq_version = first$ffiec_pq_version
  )
}

.period_row <- function(root, day, format, tables, scope, prefix) {
  paths <- file.path(root, paste0(prefix, tables, "_", format(day, "%Y%m%d"), ".parquet"))
  found <- file.exists(paths) & !dir.exists(paths)
  meta <- lapply(paths[found], function(path) {
    tryCatch(ffiec_file_metadata(path), error = function(e) NULL)
  })
  readable <- !vapply(meta, is.null, logical(1))
  complete <- all(found) && all(readable)
  src <- if (complete) .period_source(meta, tables, day, format, scope) else
    list(provenance = "incomplete")
  tibble::tibble(
    date = day, format = format, n_tables = sum(readable), complete = complete,
    missing_tables = list(tables[!found]),
    unreadable_tables = list(tables[found][!readable]),
    provenance = src$provenance, file = src$file %||% NA_character_,
    sha256 = src$sha256 %||% NA_character_,
    content_sha256 = src$content_sha256 %||% NA_character_,
    call_updated = as.Date(src$call_updated %||% NA_character_),
    downloaded_at_utc = src$downloaded_at_utc %||% NA_character_,
    converted_at_utc = src$converted_at_utc %||% NA_character_,
    ffiec_pq_version = src$ffiec_pq_version %||% NA_character_
  )
}

.inspect_periods <- function(data_dir, schema, format, tables, schedules, prefix, day = NULL) {
  root <- resolve_out_dir(data_dir, schema, prompt = FALSE)
  if (is.null(root)) stop("Provide data_dir or set DATA_DIR.")
  scope <- "*"
  if (!is.null(schedules)) {
    if (!length(schedules) || anyNA(schedules) ||
        any(!grepl("^[A-Za-z0-9]+$", schedules))) stop("Invalid schedule selection.")
    schedules <- sort(unique(tolower(schedules)), method = "radix")
    scope <- paste(schedules, collapse = ",")
    root <- file.path(root, "subsets", paste(schedules, collapse = "+"))
  }
  expected <- .quarter_tables(format, schedules)
  if (is.null(tables)) tables <- expected
  if (!length(tables) || !all(tables %in% expected)) {
    stop("Select one or more of: ", toString(expected))
  }
  tables <- unique(tables)
  .check_prefix(prefix)
  row <- function(d) .period_row(root, d, format, tables, scope, prefix)
  if (!is.null(day)) return(row(day))
  files <- list.files(root, pattern = "_[0-9]{8}[.]parquet$")
  keep <- sub("_[0-9]{8}[.]parquet$", "", files) %in% paste0(prefix, tables)
  dates <- as.Date(sub("^.*_([0-9]{8})[.]parquet$", "\\1", files[keep]), "%Y%m%d")
  dates <- sort(unique(dates[format(dates, "%m%d") %in% c("0331", "0630", "0930", "1231")]))
  if (!length(dates)) {
    return(tibble::tibble(
      date = as.Date(character()), format = character(), n_tables = integer(),
      complete = logical(), missing_tables = list(), unreadable_tables = list(),
      provenance = character(), file = character(), sha256 = character(),
      content_sha256 = character(), call_updated = as.Date(character()),
      downloaded_at_utc = character(), converted_at_utc = character(),
      ffiec_pq_version = character()
    ))
  }
  dplyr::bind_rows(lapply(dates, row))
}

#' Inspect quarterly FFIEC Parquet files offline
#'
#' Reads only Parquet footers and excludes archives. A complete quarter has
#' readable footers for all requested tables. This does not check data rows
#' or contact FFIEC. Use \code{\link{ffiec_check_pq_keys}} to check keys.
#'
#' @param data_dir Parent of the Parquet directory. Defaults to DATA_DIR.
#' @param schema Directory name. Use \code{NULL} for a direct path.
#' @param format Either \code{"tsv"} (seven tables) or \code{"xbrl"} (one).
#' @param tables Optional names of output tables to check, e.g. \code{"por"}.
#' @param schedules Optional schedule names identifying an existing subset
#'   directory created by Python. Omit to check full quarters.
#' @param prefix Optional prefix on the Parquet filenames.
#' @return A tibble with one row per date having at least one requested table.
#'   Includes counts, completeness, lists of missing or unreadable tables,
#'   and provenance (consistent, unknown, inconsistent or incomplete).
#'   Only consistent sets report a shared ZIP, hashes and build information.
#'   \code{check_ffiec()} returns one row even for an absent quarter.
#' @export
local_ffiec_periods <- function(data_dir = NULL, schema = "ffiec", format = "tsv",
                                tables = NULL, schedules = NULL, prefix = "") {
  .inspect_periods(data_dir, schema, format, tables, schedules, prefix)
}

#' @rdname local_ffiec_periods
#' @param period A quarter end as a Date, YYYY-MM-DD or YYYYMMDD string.
#' @export
check_ffiec <- function(period, data_dir = NULL, schema = "ffiec", format = "tsv",
                        tables = NULL, schedules = NULL, prefix = "") {
  .inspect_periods(data_dir, schema, format, tables, schedules, prefix, .quarter_end(period))
}

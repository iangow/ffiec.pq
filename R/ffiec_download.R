.check_flag <- function(value, name) {
  if (!is.logical(value) || length(value) != 1L || is.na(value)) {
    stop(name, " must be TRUE or FALSE.", call. = FALSE)
  }
}

.zip_name <- function(period, format) {
  product <- .zip_product(format)
  paste0("FFIEC CDR Call Bulk ", product, " ", format(period, "%m%d%Y"), ".zip")
}

.quarter_ends <- function(periods) {
  if (!length(periods)) stop("Supply one or more quarter ends.")
  days <- lapply(seq_along(periods), function(i) .quarter_end(periods[[i]]))
  sort(unique(do.call(c, days)), decreasing = TRUE)
}

# Only this adapter needs Python. Keep Python objects, including the ZIP
# bytes, on the Python side of the boundary.
.collector_request <- function(period = NULL, format = NULL, path = NULL) {
  if (!requireNamespace("reticulate", quietly = TRUE)) {
    stop("Install the R package 'reticulate' for online access to FFIEC.")
  }
  fdc <- tryCatch(
    reticulate::import("ffiec_data_collector", convert = FALSE),
    error = function(e) stop(
      "Online access requires ffiec-data-collector in the Python environment ",
      "used by reticulate. ", conditionMessage(e), call. = FALSE
    )
  )
  paths <- reticulate::import("pathlib", convert = FALSE)
  folder <- if (is.null(path)) tempdir() else dirname(path)
  client <- fdc$FFIECDownloader(download_dir = paths$Path(folder))
  on.exit(client$session$close())
  product <- fdc$Product$CALL_SINGLE
  dates <- NULL
  if (is.null(period)) {
    periods <- client$select_product(product)
    dates <- reticulate::iterate(periods, function(x) reticulate::py_to_r(x$yyyymmdd))
  } else {
    response <- client$download(
      product = product, period = format(period, "%Y%m%d"),
      format = fdc$FileFormat[[toupper(format)]], save_to_disk = FALSE
    )
    if (!reticulate::py_has_attr(response, "read")) {
      stop("FFIEC download failed: ", reticulate::py_to_r(response$error_message))
    }
    on.exit(response$close(), add = TRUE, after = FALSE)
    # Ignore any filename supplied in the HTTP headers.
    dest <- paths$Path(path)$open("wb")
    on.exit(dest$close(), add = TRUE, after = FALSE)
    reticulate::import("shutil", convert = FALSE)$copyfileobj(response, dest)
  }
  # The collector currently keeps the product-wide date on the client.
  updated <- as.Date(NA_character_)
  if (reticulate::py_has_attr(client, "_call_updated")) {
    stamp <- client[["_call_updated"]]
    if (reticulate::py_has_attr(stamp, "isoformat")) {
      value <- reticulate::py_to_r(stamp$isoformat())
      if (.valid_day(value)) updated <- as.Date(value)
    }
  }
  list(dates = dates, call_updated = updated)
}

#' List Call Report quarters available from FFIEC
#'
#' Queries the FFIEC bulk download form. Online access uses the optional
#' R package \pkg{reticulate} and the Python package \code{ffiec-data-collector}.
#' Local processing, inventory and offline updates do not require Python.
#'
#' @return A tibble of quarter ends (\code{date}), newest first, and the
#'   product-wide \code{call_updated} date, or \code{NA} when unavailable.
#' @seealso \code{\link{download_ffiec_file}}, \code{\link{update_ffiec}}
#' @export
available_ffiec <- function() {
  listing <- .collector_request()
  if (!length(listing$dates)) stop("No FFIEC Call Report dates returned.")
  tibble::tibble(date = .quarter_ends(listing$dates), call_updated = listing$call_updated)
}

.write_receipt <- function(path, hash, content, updated) {
  # Keep each field on one line for the Python DCF reader.
  fields <- c(
    paste("URL:", .ffiec_url), paste("File:", basename(path)),
    paste("Size-Bytes:", sprintf("%.0f", file.size(path))),
    paste("SHA256:", hash), paste("Content-SHA256:", content),
    paste("Downloaded-At-UTC:", .utc_now()),
    if (!is.na(updated)) paste("Call-Updated:", as.character(updated))
  )
  writeLines(fields, paste0(path, ".dcf"))
  if (!.receipt_matches(.read_receipt(path), sprintf("%.0f", file.size(path)),
                        hash, content)) {
    stop("Unable to verify staged download receipt.")
  }
}

#' Download a quarterly FFIEC bulk ZIP
#'
#' Reuses a valid cached ZIP without contacting FFIEC or loading Python.
#' If a cached file is invalid, use \code{force = TRUE} to replace it.
#' Online access requires \pkg{reticulate} and \code{ffiec-data-collector}.
#' Downloads are staged and checked for the expected quarter, member names,
#' multipart schedules and CRCs before installing the ZIP and its DCF receipt.
#' Identical ZIP bytes renew only the receipt.
#'
#' @param period A quarter end as a Date, YYYY-MM-DD or YYYYMMDD string.
#' @param raw_data_dir Parent of the ZIP directory. Defaults to RAW_DATA_DIR.
#' @param schema Directory name. Use \code{NULL} for a direct path.
#' @param format Either \code{"tsv"} or \code{"xbrl"}.
#' @param force Fetch a new copy even when the file is cached.
#' @param archive Save the previous ZIP and receipt under \code{archive/}
#'   if the ZIP changes. Defaults to \code{FALSE} for standalone downloads.
#' @return Absolute path to the cached ZIP.
#' @seealso \code{\link{available_ffiec}}, \code{\link{cached_ffiec}},
#'   \code{\link{update_ffiec}}
#' @export
download_ffiec_file <- function(period, raw_data_dir = NULL, schema = "ffiec",
                                format = "tsv", force = FALSE, archive = FALSE) {
  day <- .quarter_end(period)
  .check_flag(force, "force")
  .check_flag(archive, "archive")
  name <- .zip_name(day, format)
  root <- resolve_in_dir(raw_data_dir, schema)
  if (is.null(root)) stop("Provide raw_data_dir or set RAW_DATA_DIR.")
  target <- file.path(root, name)
  if (!force && file.exists(target)) {
    .content_hash(target, .zip_manifest(target, day, format))
    return(normalizePath(target, mustWork = TRUE))
  }

  stage <- .new_stage(root)
  on.exit(unlink(stage, recursive = TRUE))
  path <- file.path(stage, name)
  download <- .collector_request(day, format, path)
  content <- .content_hash(path, .zip_manifest(path, day, format))
  hash <- .file_hash(path)
  .write_receipt(path, hash, content, download$call_updated)
  .publish(stage, c(name, paste0(name, ".dcf")), archive, zip_digest = hash)
  normalizePath(target, mustWork = TRUE)
}

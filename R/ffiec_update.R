.update_listing <- function(raw, format, periods, refresh, offline) {
  cache <- ffiec_list_zips(raw, schema = NULL, type = format)
  if (!is.null(periods)) cache <- cache[cache$date %in% periods, ]
  if (anyDuplicated(cache$date)) stop("Multiple ", format, " ZIPs for the same quarter.")

  if (offline) {
    if (!nrow(cache)) stop("No cached FFIEC ZIP files found.")
    dates <- sort(cache$date, decreasing = TRUE)
    recent <- dates[0]
    release <- as.Date(NA_character_)
  } else {
    listing <- available_ffiec()
    dates <- listing$date
    release <- listing$call_updated[1]
    # The rolling window always refers to the full FFIEC listing.
    n <- if (identical(refresh, "all")) length(dates) else min(refresh, length(dates))
    recent <- dates[seq_len(n)]
  }
  if (!is.null(periods)) {
    missing <- periods[!periods %in% dates]
    if (length(missing)) {
      stop("Quarters unavailable from ", if (offline) "the cache" else "FFIEC",
           ": ", toString(as.character(missing)))
    }
    dates <- dates[dates %in% periods]
  }
  tibble::tibble(
    date = dates, recent = dates %in% recent, call_updated = release,
    path = cache$zipfile[match(dates, cache$date)]
  )
}

# A matching receipt and ZIP hash avoid decompressing the archive on each
# update. Outside the refresh window a validated manual ZIP can fill a gap.
.cached_source <- function(path, day, format, recent, release, offline) {
  if (is.na(path)) return(list(fetch = "missing_zip"))
  receipt <- .read_receipt(path)
  if (recent) {
    stamp <- receipt[["Call-Updated"]]
    if (is.null(stamp) || is.na(release) || as.Date(stamp) < release) {
      return(list(fetch = "refresh"))
    }
  }
  if (!is.null(receipt) &&
      identical(receipt[["Size-Bytes"]], sprintf("%.0f", file.size(path))) &&
      identical(receipt$SHA256, .file_hash(path))) {
    return(.receipt_source(receipt))
  }
  if (recent) return(list(fetch = "invalid_zip"))
  row <- .cached_row(path, day, format, verify = TRUE)
  if (is.na(row$sha256)) {
    if (offline) stop("Cannot use cached ZIP offline: ", path)
    return(list(fetch = "invalid_zip"))
  }
  list(hash = row$sha256, content = row$content_sha256)
}

.receipt_source <- function(receipt) {
  list(hash = receipt$SHA256, content = receipt[["Content-SHA256"]] %||% NA_character_)
}

.build_reason <- function(report, force_rebuild, recent) {
  if (force_rebuild) return("force_rebuild")
  if (!report$complete) {
    if (report$n_tables == 0L && !length(report$unreadable_tables[[1]])) {
      return("missing")
    }
    return("incomplete")
  }
  if (report$provenance == "inconsistent") return("inconsistent")
  if (recent && report$provenance == "unknown") return("unknown_provenance")
  NULL
}

.same_source <- function(report, source) {
  identical(report$sha256, source$hash) ||
    (!is.na(source$content) && identical(report$content_sha256, source$content))
}

#' Update a local FFIEC Call Report repository
#'
#' Fill historical gaps and check the latest 24 listed quarters for
#' revisions. A first run against an empty repository may fetch the whole
#' history. Use \code{dry_run = TRUE} to preview it or \code{periods} to
#' limit downloads and conversions.
#'
#' @param data_dir Parent of the Parquet directory. Defaults to DATA_DIR.
#' @param raw_data_dir Parent of the ZIP directory. Defaults to RAW_DATA_DIR.
#' @param schema Subdirectory of both parents. Use \code{NULL} for direct paths.
#' @param format Either \code{"tsv"} or \code{"xbrl"}.
#' @param schedules Optional TSV selection as in \code{\link{ffiec_process}}.
#' @param periods Optional vector of quarter ends as Dates, YYYY-MM-DD or
#'   YYYYMMDD strings. The window is determined before this filter.
#' @param refresh Number of latest FFIEC quarters to check (default 24).
#'   Use \code{"all"} for the entire history or \code{0} for repairs only.
#' @param archive Preserve replaced ZIPs, receipts and Parquet files.
#' @param dry_run Report planned work without downloading ZIPs or writing files.
#'   An online preview still queries the FFIEC listing.
#' @param force_download Fetch every selected ZIP regardless of its receipt.
#' @param force_rebuild Rebuild every selected quarter even if unchanged.
#' @param offline Use only existing local ZIPs. Requires no Python or network.
#' @param quiet Suppress progress messages.
#' @details
#' Online updates use \code{\link{available_ffiec}}. Within the window,
#' refresh when the product-wide Call Updated date advances, the date is
#' unknown or the ZIP fails verification. Complete older quarters are left
#' alone. Missing, unreadable or inconsistent tables trigger a rebuild.
#' Complete legacy quarters with unknown provenance are rebuilt on refresh.
#'
#' A matching ZIP or uncompressed content hash allows reuse of a complete
#' build. Each successful download is saved before conversion so a retry
#' can use the checked ZIP. Processing leaves the aggregate log untouched.
#' Offline updates compare known builds against local ZIPs and repair gaps.
#' Use \code{force_rebuild = TRUE} to replace legacy files offline.
#'
#' @return A tibble of quarters requiring work, newest first, with columns
#'   \code{date}, \code{format}, \code{call_updated}, \code{reason},
#'   \code{download} and \code{rebuild}. During a preview, \code{NA} for
#'   \code{rebuild} means a fresh ZIP must be compared first. An empty tibble
#'   means no work is needed.
#' @examples
#' \dontrun{
#' update_ffiec(dry_run = TRUE)
#' update_ffiec(periods = "2026-09-30", quiet = FALSE)
#' update_ffiec(offline = TRUE, force_rebuild = TRUE)
#' }
#' @export
update_ffiec <- function(data_dir = NULL, raw_data_dir = NULL, schema = "ffiec",
                         format = "tsv", schedules = NULL, periods = NULL,
                         refresh = 24L, archive = TRUE, dry_run = FALSE,
                         force_download = FALSE, force_rebuild = FALSE,
                         offline = FALSE, quiet = TRUE) {
  .check_flag(archive, "archive")
  .check_flag(dry_run, "dry_run")
  .check_flag(force_download, "force_download")
  .check_flag(force_rebuild, "force_rebuild")
  .check_flag(offline, "offline")
  .check_flag(quiet, "quiet")
  if (offline && force_download) stop("Cannot force a download offline.")
  if (!identical(refresh, "all") &&
      (!is.numeric(refresh) || length(refresh) != 1L || !is.finite(refresh) ||
       refresh < 0 || refresh != floor(refresh))) {
    stop("refresh must be a nonnegative integer or 'all'.")
  }
  schedules <- .normalize_schedules(schedules)
  tables <- .quarter_tables(format, schedules)
  if (!is.null(periods)) periods <- .quarter_ends(periods)
  prompt <- interactive() && !dry_run
  raw <- resolve_in_dir(raw_data_dir, schema, prompt = prompt)
  out <- resolve_out_dir(data_dir, schema, prompt = prompt)
  if (is.null(raw)) stop("Provide raw_data_dir or set RAW_DATA_DIR.")
  if (is.null(out)) stop("Provide data_dir or set DATA_DIR.")
  listing <- .update_listing(raw, format, periods, refresh, offline)
  empty <- tibble::tibble(
    date = as.Date(character()), format = character(), call_updated = as.Date(character()),
    reason = character(), download = logical(), rebuild = logical()
  )
  rows <- vector("list", nrow(listing))
  downloaded <- FALSE
  for (i in seq_len(nrow(listing))) {
    day <- listing$date[i]
    release <- listing$call_updated[i]
    recent <- force_download || listing$recent[i]
    report <- check_ffiec(day, out, schema = NULL, format = format,
                          schedules = schedules, tables = tables)
    build <- .build_reason(report, force_rebuild, recent)
    if (is.null(build) && !recent && (!offline || report$provenance == "unknown")) next

    path <- listing$path[i]
    source <- if (force_download) {
      list(fetch = "force_download")
    } else {
      .cached_source(path, day, format, recent, release, offline)
    }
    fetch <- source$fetch
    if (!is.null(fetch)) {
      target <- file.path(raw, .zip_name(day, format))
      if (!is.na(path) && !file.exists(target)) {
        stop("Rename ", path, " to ", basename(target), " before refresh.")
      }
      if (!dry_run) {
        if (downloaded) Sys.sleep(1)
        if (!quiet) message("Downloading ", format, " ", day)
        path <- download_ffiec_file(day, raw, schema = NULL, format = format,
                                    force = TRUE, archive = archive)
        downloaded <- TRUE
        receipt <- .read_receipt(path)
        if (is.null(receipt)) stop("Missing download receipt for ", path)
        source <- .receipt_source(receipt)
      }
    }

    rebuild <- if (!is.null(build)) {
      TRUE
    } else if (dry_run && !is.null(fetch)) {
      NA
    } else {
      !.same_source(report, source)
    }
    if (is.null(fetch) && !rebuild) next
    if (!dry_run && rebuild) {
      if (!quiet) message("Converting ", format, " ", day)
      if (format == "tsv") {
        ffiec_process(path, data_dir = out, schema = NULL, schedules = schedules,
                      archive = archive)
      } else {
        ffiec_process_xbrls(path, data_dir = out, schema = NULL, archive = archive)
      }
    }
    rows[[i]] <- tibble::tibble(
      date = day, format = format, call_updated = release,
      reason = build %||% fetch %||% "source_changed",
      download = !is.null(fetch), rebuild = rebuild
    )
  }
  dplyr::bind_rows(empty, rows)
}

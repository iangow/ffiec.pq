#' Process FFIEC XBRL bulk zip files
#'
#' Reads FFIEC bulk XBRL zip files (each containing many \code{*.xbrl.xml} inner
#' files), extracts reported XBRL facts, and writes a Parquet file per zipfile
#' into the resolved Parquet output directory.
#'
#' Directory resolution follows the same rules as \code{ffiec_process()}:
#' \code{raw_data_dir} / \code{RAW_DATA_DIR} for inputs and
#' \code{data_dir} / \code{DATA_DIR} for outputs, optionally with a schema
#' subdirectory when \code{schema} is non-\code{NULL}.
#'
#' @param zipfiles Optional character vector of FFIEC bulk XBRL zip file paths.
#'   If \code{NULL}, zip files are discovered automatically in the resolved input
#'   directory (using \code{ffiec_list_zips(type = "xbrl")}).
#' @param raw_data_dir Optional parent directory containing FFIEC bulk zip files.
#' @param data_dir Optional parent directory for Parquet output.
#' @param schema Schema subdirectory name (default \code{"ffiec"}). Set to
#'   \code{NULL} to use \code{raw_data_dir} / \code{data_dir} directly.
#' @param use_multicore Logical; if \code{TRUE} and packages \code{future} and
#'   \code{furrr} are installed, process zip files in parallel using
#'   \code{future::multisession()}.
#' @details Filings are parsed individually and written to one Parquet file
#'   per quarter in row groups of at most 65,536 facts. Memory use depends on
#'   the largest filing and the buffered facts. Each parallel worker processes
#'   a separate quarter.
#' @param ns_prefix XML namespace prefix to extract (default \code{"cc"}).
#' @param prefix Optional filename prefix for output Parquet file names.
#' @param archive Preserve replaced files under \code{archive/}. Defaults
#'   to \code{FALSE}. Each quarter is staged and checked before replacement.
#'
#' @return A tibble with one row per processed zipfile, including the output
#'   Parquet basename. The attribute \code{"out_dir"} contains the resolved
#'   output directory.
#'
#' @export
ffiec_process_xbrls <- function(zipfiles = NULL,
                                raw_data_dir = NULL,
                                data_dir = NULL,
                                schema = "ffiec",
                                use_multicore = FALSE,
                                ns_prefix = "cc",
                                prefix = "",
                                archive = FALSE) {
  .check_prefix(prefix)
  dirs <- resolve_dirs(raw_data_dir, data_dir, schema, zipfiles, "xbrl", archive)
  out_dir <- dirs$out_dir
  rows <- .map_quarters(
    dirs$zipfiles, process_xbrl_zip, use_multicore, out_dir = out_dir,
    ns_prefix = ns_prefix, prefix = prefix, archive = archive
  )
  out <- dplyr::bind_rows(rows)
  attr(out, "out_dir") <- out_dir
  out
}


#' @keywords internal
#' @noRd
process_xbrl_zip <- function(zipfile, out_dir, ns_prefix, prefix, archive) {

  if (!requireNamespace("xml2", quietly = TRUE)) {
    stop("Package 'xml2' is required to process XBRL files.", call. = FALSE)
  }

  source <- .source_info(zipfile, "xbrl")
  date <- source$day
  date_raw <- format(date, "%Y%m%d")
  stage <- .new_stage(out_dir)
  on.exit(unlink(stage, recursive = TRUE))
  out_path <- file.path(stage, sprintf("%sxbrl_%s.parquet", prefix, date_raw))
  .write_xbrl(zipfile, source, out_path, ns_prefix)
  .publish_quarter(stage, zipfile, source, archive, prefix)

  tibble::tibble(
    zipfile  = basename(zipfile),
    date_raw = date_raw,
    date     = date,
    parquet  = basename(out_path)
  )
}

.write_xbrl <- function(zipfile, source, path, ns_prefix) {
  prototype <- tibble::tibble(
    IDRSSD = integer(), date = as.Date(character()), schedule = character(),
    item = character(), unitRef = character(), decimals = character(),
    value = character(), n_attrs = integer()
  )
  meta <- c(source$meta, list(ffiec_table = "xbrl", ffiec_ns_prefix = ns_prefix))
  stream <- .parquet_stream(path, prototype, meta)
  on.exit(stream$close())
  con <- file(zipfile, "rb")
  on.exit(close(con), add = TRUE)
  for (i in seq_len(nrow(source$files))) {
    xml <- .read_member(zipfile, source$files, i, con)
    facts <- process_xbrl_inner_file(xml, source$files$filename[i],
                                     ns_prefix, source$day)
    stream$append(facts)
  }
  stream$flush()
}

process_xbrl_inner_file <- function(xml, inner_file, ns_prefix, day) {
  doc <- xml2::read_xml(xml)
  nodes <- xml2::xml_find_all(doc, paste0(".//", ns_prefix, ":*"))

  # A filing reuses each context for many facts. Parse each distinct
  # reference once and map the results back in document order.
  refs <- xml2::xml_attr(nodes, "contextRef")
  contexts <- unique(refs)
  parts <- stringr::str_match(
    contexts, "^([^_]+)_([0-9]+)_([0-9]{4}-[0-9]{2}-[0-9]{2})$"
  )
  ids <- suppressWarnings(as.integer(parts[, 3]))
  if (!length(nodes) || anyNA(parts) || anyNA(ids) ||
      any(parts[, 4] != as.character(day))) {
    stop("Invalid or missing XBRL facts for ", day, " in ", inner_file)
  }
  index <- match(refs, contexts)
  tibble::new_tibble(list(
    IDRSSD = ids[index], date = rep(day, length(nodes)),
    schedule = parts[index, 2], item = xml2::xml_name(nodes),
    unitRef = xml2::xml_attr(nodes, "unitRef"),
    decimals = xml2::xml_attr(nodes, "decimals"),
    value = xml2::xml_text(nodes), n_attrs = lengths(xml2::xml_attrs(nodes))
  ), nrow = length(nodes))
}

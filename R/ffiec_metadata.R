.utc_now <- function() format(Sys.time(), "%Y-%m-%dT%H:%M:%OS6Z", tz = "UTC")

# Use the same serialization as python/scripts/export-data.R.
.schema_hash <- function() {
  sink <- arrow::BufferOutputStream$create()
  arrow::write_parquet(ffiec_schema, sink, compression = "zstd")
  digest::digest(as.raw(sink$finish()), algo = "sha256", serialize = FALSE)
}

.source_info <- function(zipfile, format, schedules = NULL) {
  day <- .zip_period(zipfile, format)
  hash <- .file_hash(zipfile)
  manifest <- .zip_manifest(zipfile, day, format, schedules)
  content <- .content_hash(zipfile, manifest)
  size <- sprintf("%.0f", file.size(zipfile))
  meta <- list(
    ffiec_source_file = basename(zipfile), ffiec_source_sha256 = hash,
    ffiec_source_bytes = size,
    ffiec_period = as.character(day), ffiec_format = format,
    ffiec_schedules = .schedule_scope(schedules), ffiec_writer = "R",
    ffiec_pq_version = as.character(getNamespaceVersion("ffiec.pq")),
    converted_at_utc = .utc_now()
  )
  if (format == "tsv") meta$ffiec_schema_sha256 <- .schema_hash()
  f <- .read_receipt(zipfile)
  if (.receipt_matches(f, size, hash, content)) {
    # Subsets verify the compressed ZIP but only open selected members.
    # A matching receipt can supply the hash of the full uncompressed data.
    if (is.null(content)) content <- f[["Content-SHA256"]]
    meta$ffiec_source_url <- f$URL
    meta$downloaded_at_utc <- f[["Downloaded-At-UTC"]]
    meta$ffiec_call_updated <- f[["Call-Updated"]]
  }
  meta$ffiec_content_sha256 <- content
  list(day = day, files = manifest$data, meta = meta, schedules = schedules)
}

.receipt_matches <- function(f, size, hash, content) {
  !is.null(f) && identical(f[["Size-Bytes"]], size) &&
    identical(f$SHA256, hash) &&
    (is.null(content) || is.null(f[["Content-SHA256"]]) ||
       identical(f[["Content-SHA256"]], content))
}

.write_parquet <- function(df, path, metadata) {
  tab <- arrow::as_arrow_table(df)
  tab <- tab$ReplaceSchemaMetadata(c(tab$schema$metadata, metadata))
  arrow::write_parquet(tab, sink = path)
}

#' Read FFIEC provenance from a Parquet file
#'
#' Reads only the footer, including the source ZIP identity, output table,
#' package version and UTC conversion time recorded by R or Python.
#' A download time is recorded only for a matching ZIP receipt.
#'
#' @param path Path to one Parquet file.
#' @return A named list of character values. Files without FFIEC provenance
#'   return an empty list. An unreadable footer raises an error.
#' @export
ffiec_file_metadata <- function(path) {
  file <- arrow::ReadableFile$create(path.expand(path))
  on.exit(file$close())
  reader <- arrow::ParquetFileReader$create(file)
  fields <- reader$GetSchema()$metadata
  if (!length(fields)) return(list())
  keep <- startsWith(names(fields), "ffiec_") |
    names(fields) %in% c("converted_at_utc", "downloaded_at_utc")
  if (!any(keep)) return(list())
  fields[keep]
}

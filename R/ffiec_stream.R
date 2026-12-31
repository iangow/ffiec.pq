# Buffer at most one row group, apart from an individual large filing or
# item. A fixed schema also creates a readable file for a type with no rows.
.parquet_stream <- function(path, prototype, metadata, batch_size = 65536L) {
  tab <- arrow::as_arrow_table(prototype)
  tab <- tab$ReplaceSchemaMetadata(c(tab$schema$metadata, metadata))
  props <- arrow::ParquetWriterProperties$create(
    names(prototype), version = "2.4", compression = "zstd"
  )
  sink <- arrow::FileOutputStream$create(path)
  writer <- tryCatch(
    arrow::ParquetFileWriter$create(tab$schema, sink, properties = props),
    error = function(e) {
      sink$close()
      stop(e)
    }
  )
  buffer <- list()
  rows <- 0L
  flush <- function() {
    if (!rows) return(invisible(NULL))
    batch <- arrow::as_arrow_table(dplyr::bind_rows(buffer))
    writer$WriteTable(batch, chunk_size = batch_size)
    buffer <<- list()
    rows <<- 0L
    invisible(NULL)
  }
  append <- function(data) {
    n <- nrow(data)
    if (!n) return(invisible(NULL))
    if (rows + n > batch_size) flush()
    buffer[[length(buffer) + 1L]] <<- data
    rows <<- rows + n
    if (rows >= batch_size) flush()
    invisible(NULL)
  }
  # Callers flush only on success and always close before validating or
  # removing the staged output.
  close <- function() {
    on.exit(sink$close())
    writer$Close()
  }
  list(append = append, flush = flush, close = close)
}

# Try every writer even if one fails to finalize, then propagate the error.
.close_streams <- function(streams) {
  failure <- NULL
  for (stream in streams) {
    tryCatch(stream$close(), error = function(e) failure <<- e)
  }
  if (!is.null(failure)) stop(failure)
  invisible(NULL)
}

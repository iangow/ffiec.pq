.ffiec_url <- "https://cdr.ffiec.gov/public/pws/downloadbulkdata.aspx"

.quarter_end <- function(period) {
  if (length(period) != 1L || is.na(period)) stop("Expected one quarter end.")
  if (is.character(period)) {
    fmt <- if (grepl("^[0-9]{8}$", period)) "%Y%m%d" else "%Y-%m-%d"
    day <- as.Date(period, format = fmt)
    if (is.na(day) || format(day, fmt) != period) stop("Invalid quarter end.")
    period <- day
  }
  if (!inherits(period, "Date") ||
      !format(period, "%m%d") %in% c("0331", "0630", "0930", "1231")) {
    stop("Expected a quarter end, got ", period)
  }
  period
}

.zip_product <- function(format) {
  if (identical(format, "tsv")) return("All Schedules")
  if (identical(format, "xbrl")) return("XBRL")
  stop("Expected 'tsv' or 'xbrl'.")
}

.zip_period <- function(path, format) {
  product <- .zip_product(format)
  pattern <- paste0("^FFIEC CDR Call Bulk ", product, " ([0-9]{8})[.]zip$")
  token <- stringr::str_match(
    basename(path), stringr::regex(pattern, ignore_case = TRUE)
  )[, 2]
  if (is.na(token)) stop("Unexpected FFIEC ", format, " ZIP name: ", basename(path))
  .quarter_end(as.Date(token, "%m%d%Y"))
}

.input_files <- function(paths, format) {
  if (!length(paths)) stop("No FFIEC ZIP files supplied.")
  paths <- normalizePath(paths, mustWork = TRUE)
  dates <- vapply(paths, function(p) as.character(.zip_period(p, format)), "")
  if (anyDuplicated(dates)) stop("Multiple ZIPs for the same quarter.")
  bad <- !utils::file_test("-f", paths) | file.size(paths) == 0
  if (any(bad)) stop("Missing or empty ZIP: ", paths[which(bad)[1]])
  paths
}

.valid_digest <- function(x) {
  is.character(x) && length(x) == 1L && grepl("^[a-f0-9]{64}$", x)
}

.valid_day <- function(x) {
  is.character(x) && length(x) == 1L &&
    grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", x) &&
    !is.na(as.Date(x, "%Y-%m-%d"))
}

.valid_utc <- function(x) {
  is.character(x) && length(x) == 1L &&
    grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}([.][0-9]+)?Z$", x) &&
    !is.na(as.POSIXct(x, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC"))
}

.read_receipt <- function(path) {
  dcf <- paste0(path, ".dcf")
  if (!file.exists(dcf)) return(NULL)
  tryCatch({
    lines <- readLines(dcf, warn = FALSE, encoding = "UTF-8")
    if (anyDuplicated(sub(":.*", "", lines))) return(NULL)
    record <- read.dcf(dcf)
    if (nrow(record) != 1L) return(NULL)
    f <- as.list(record[1, ])
    if (!identical(f$URL, .ffiec_url) ||
        !identical(f$File, basename(path)) ||
        !.valid_digest(f$SHA256) ||
        !isTRUE(grepl("^[1-9][0-9]*$", f[["Size-Bytes"]])) ||
        !.valid_utc(f[["Downloaded-At-UTC"]]) ||
        (!is.null(f[["Call-Updated"]]) && !.valid_day(f[["Call-Updated"]])) ||
        (!is.null(f[["Content-SHA256"]]) && !.valid_digest(f[["Content-SHA256"]]))) {
      return(NULL)
    }
    f
  }, error = function(e) NULL, warning = function(w) NULL)
}

# Use the same canonical names for paths, provenance and member selection.
.normalize_schedules <- function(schedules) {
  if (is.null(schedules)) return(NULL)
  if (!is.character(schedules) || !length(schedules) || anyNA(schedules) ||
      any(!grepl("^[A-Za-z0-9]+$", schedules))) {
    stop("Invalid schedule selection. Supply names such as RC, RI or POR.")
  }
  sort(unique(stringr::str_to_lower(schedules, locale = "en")), method = "radix")
}

.schedule_scope <- function(schedules) {
  if (is.null(schedules)) "*" else paste(schedules, collapse = ",")
}

# Check all member names and dates, then validate the requested parts.
.zip_manifest <- function(path, period, format, schedules = NULL) {
  entries <- zip::zip_list(path)
  entries <- entries[entries$type == "file", , drop = FALSE]
  entries$crc <- stringr::str_pad(as.character(entries$crc32), 8L, pad = "0")
  files <- entries$filename
  if (anyDuplicated(files)) stop("Duplicate ZIP member in ", basename(path))
  token <- format(period, "%m%d%Y")
  if (format == "xbrl") {
    selected <- endsWith(files, ".xbrl.xml")
    filings <- files[selected]
    if (!length(filings) || !all(endsWith(filings, paste0(" ", token, ".xbrl.xml")))) {
      stop("Expected XBRL filings for ", period)
    }
    data <- entries[selected, , drop = FALSE]
  } else {
    selected <- tolower(basename(files)) != "readme.txt"
    files <- files[selected]
    matches <- stringr::str_match(basename(files), stringr::regex(paste0(
      "^FFIEC CDR Call (?:Schedule ([A-Za-z0-9]+)|Bulk POR) ", token,
      "(?:\\s*\\(([0-9]+) of ([0-9]+)\\))?[.]txt$"
    ), ignore_case = TRUE))
    if (anyNA(matches[, 1])) stop("Unexpected member for ", period)
    por <- is.na(matches[, 2])
    keys <- stringr::str_to_lower(matches[, 2], locale = "en")
    keys[por] <- "por"
    if (is.null(schedules)) {
      if (sum(por) != 1L || all(por)) stop("Expected one POR and schedules for ", period)
    } else {
      absent <- setdiff(schedules, keys)
      if (length(absent)) stop("Missing schedule ", toString(absent), " for ", period)
      keep <- keys %in% schedules
      files <- files[keep]
      matches <- matches[keep, , drop = FALSE]
      por <- por[keep]
      keys <- keys[keep]
      if (sum(por) > 1L) stop("Multiple POR files for ", period)
    }
    data <- tibble::tibble(
      file = files, schedule = ifelse(por, NA_character_, keys), date = period,
      date_raw = format(period, "%Y%m%d"),
      part = as.integer(matches[, 3]), n_parts = as.integer(matches[, 4])
    )
    groups <- split(seq_along(files), keys)
    for (i in groups) {
      if (length(i) == 1L && is.na(matches[i, 3])) next
      if (anyNA(data$part[i]) || anyNA(data$n_parts[i]) ||
          any(data$n_parts[i] != length(i)) ||
          !identical(sort(data$part[i]), seq_along(i))) {
        stop("Invalid multipart schedule: ", files[i[1]])
      }
    }
  }
  list(entries = entries, selected = selected, data = data,
       schedules = schedules, format = format)
}

.file_hash <- function(path) {
  digest::digest(file = path, algo = "sha256", serialize = FALSE)
}

# Opening unz() by name scans the ZIP directory for each of thousands of
# filings. For unencrypted DEFLATE entries use the offset and sizes supplied
# by zip_list(), including ZIP64 sizes. The 30-byte local header gives the
# filename and extra-field lengths that precede the compressed bytes.
.inflate_filing <- function(con, entries, i) {
  if (!identical(entries$encryption[i], "none")) return(NULL)
  seek(con, entries$offset[i], origin = "start")
  header <- readBin(con, "raw", 30L)
  if (length(header) != 30L || !identical(header[1:4], charToRaw("PK\003\004"))) {
    stop("Invalid ZIP header for ", entries$filename[i])
  }
  if (!identical(header[9:10], as.raw(c(8, 0)))) return(NULL)
  lengths <- readBin(header[27:30], integer(), n = 2L, size = 2L,
                     signed = FALSE, endian = "little")
  name <- readBin(con, "raw", lengths[1])
  if (!identical(name, charToRaw(enc2utf8(entries$filename[i])))) {
    stop("ZIP member name mismatch for ", entries$filename[i])
  }
  seek(con, lengths[2], origin = "current")
  n <- entries$compressed_size[i]
  compressed <- readBin(con, "raw", n)
  if (length(compressed) != n) stop("Truncated ZIP member: ", entries$filename[i])
  inflated <- zip::inflate(compressed, raw = TRUE,
                           size = entries$uncompressed_size[i] + 1)
  if (inflated$bytes_read != n) stop("Invalid DEFLATE stream for ", entries$filename[i])
  inflated$output
}

.read_member <- function(path, entries, i, con = NULL) {
  size <- entries$uncompressed_size[i]
  bytes <- if (!is.null(con)) .inflate_filing(con, entries, i)
  if (is.null(bytes)) {
    input <- unz(path, entries$filename[i], open = "rb")
    on.exit(close(input))
    bytes <- readBin(input, "raw", n = size + 1)
  }
  if (length(bytes) != size ||
      digest::digest(bytes, algo = "crc32", serialize = FALSE) != entries$crc[i]) {
    stop("ZIP integrity check failed for ", entries$filename[i])
  }
  bytes
}

# Check CRCs one member at a time. Only a full read can produce a content
# digest, computed over sorted pairs of filename and content SHA-256 hashes.
.content_hash <- function(path, manifest) {
  entries <- manifest$entries
  con <- NULL
  if (manifest$format == "xbrl") {
    con <- file(path, "rb")
    on.exit(close(con))
  }
  sha <- function(x) digest::digest(x, algo = "sha256", serialize = FALSE, raw = TRUE)
  full <- is.null(manifest$schedules)
  indices <- if (full) {
    order(enc2utf8(entries$filename), method = "radix")
  } else {
    match(manifest$data$file, entries$filename)
  }
  parts <- lapply(indices, function(i) {
    name <- entries$filename[i]
    bytes <- .read_member(path, entries, i, con)
    if (full && manifest$selected[i]) c(sha(charToRaw(enc2utf8(name))), sha(bytes))
  })
  if (full) digest::digest(do.call(c, parts), algo = "sha256", serialize = FALSE)
}

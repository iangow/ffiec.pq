test_zip <- function(folder, files, kind = "All Schedules", token = "09302026") {
  path <- file.path(folder, paste("FFIEC CDR Call Bulk", kind, paste0(token, ".zip")))
  src <- tempfile()
  dir.create(src)
  on.exit(unlink(src, recursive = TRUE))
  for (name in names(files)) {
    writeLines(files[[name]], file.path(src, name), sep = "\r\n", useBytes = TRUE)
  }
  zip::zipr(path, names(files), root = src)
  path
}

test_members <- function(value = "2.8921%") {
  list(
    "FFIEC CDR Call Bulk POR 09302026.txt" = c(
      '"IDRSSD"\tFDIC Certificate Number\tFinancial Institution Zip Code',
      "37\t0\t01007"
    ),
    "FFIEC CDR Call Schedule RCR 09302026.txt" = c(
      '"IDRSSD"\tRCFALE89\tRCFALE90\tRCON2170\t',
      "\tStandard\tBuffer\tAssets\t",
      paste0("37\t0.7500%\t", value, "\t999\t")
    )
  )
}

test_receipt <- function(path, digest = .file_hash(path)) {
  manifest <- .zip_manifest(path, as.Date("2026-09-30"), "tsv")
  writeLines(c(
    paste("URL:", .ffiec_url), paste("File:", basename(path)),
    paste("Size-Bytes:", file.size(path)), paste("SHA256:", digest),
    paste("Content-SHA256:", .content_hash(path, manifest)),
    "Downloaded-At-UTC: 2026-12-31T10:20:30.000123Z",
    "Call-Updated: 2026-12-15"
  ), paste0(path, ".dcf"))
}

file_hashes <- function(dir) {
  files <- list.files(dir, pattern = "[.]parquet$", full.names = TRUE)
  stats::setNames(vapply(files, .file_hash, ""), basename(files))
}

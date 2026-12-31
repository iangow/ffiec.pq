test_that("XBRL row groups retain document order, types, attributes and context", {
  skip_if_not_installed("xml2")
  tmp <- withr::local_tempdir()
  # Force group boundaries and a final partial group with tiny filings.
  open_stream <- .parquet_stream
  testthat::local_mocked_bindings(.parquet_stream = function(path, prototype, metadata, ...) {
    open_stream(path, prototype, metadata, batch_size = 2L)
  })
  wrap <- function(x) paste0('<xbrl xmlns:f="urn:f" xmlns:g="urn:g">', x, '</xbrl>')
  files <- list(
    "FI 37 09302026.xbrl.xml" = wrap(paste0(
      '<f:A contextRef="CI_37_2026-09-30">  abc &amp; xyz  </f:A>',
      '<g:Other>omit</g:Other>',
      '<f:B contextRef="CI_37_2026-09-30">0042</f:B>'
    )),
    "FI 45 09302026.xbrl.xml" = wrap(paste0(
      '<f:A contextRef="CI_45_2026-09-30" unitRef="USD" decimals="0">9</f:A>',
      '<f:B contextRef="CY_45_2026-09-30" extra="test">2</f:B>'
    )),
    "FI 99 09302026.xbrl.xml" = wrap(
      '<f:C contextRef="CI_99_2026-09-30" unitRef="PURE">0.0100</f:C>'
    )
  )
  run <- function(x) {
    path <- test_zip(tmp, x, kind = "XBRL")
    ffiec_process_xbrls(path, data_dir = tmp, ns_prefix = "f", archive = TRUE)
  }
  log <- run(files)
  root <- file.path(tmp, "ffiec")
  dest <- file.path(root, log$parquet)
  expect_equal(arrow::ParquetFileReader$create(dest)$num_row_groups, 3L)
  actual <- arrow::read_parquet(dest)
  expect_identical(actual, tibble::tibble(
    IDRSSD = c(37L, 37L, 45L, 45L, 99L),
    date = rep(as.Date("2026-09-30"), 5L),
    schedule = c("CI", "CI", "CI", "CY", "CI"),
    item = c("A", "B", "A", "B", "C"),
    unitRef = c(NA, NA, "USD", NA, "PURE"),
    decimals = c(NA, NA, "0", NA, NA),
    value = c("  abc & xyz  ", "0042", "9", "2", "0.0100"),
    n_attrs = c(1L, 1L, 3L, 2L, 2L)
  ))
  expect_equal(ffiec_file_metadata(dest)$ffiec_ns_prefix, "f")
  before <- file_hashes(root)
  for (bad in c('<f:C/>', '<g:Other/>',
                '<f:C contextRef="CI_99_2026-06-30">1</f:C>',
                '<f:C contextRef="CI_99_2026-09-30_bad">1</f:C>')) {
    files[[3]] <- wrap(bad)
    expect_error(run(files), "Invalid or missing XBRL facts")
  }
  expect_identical(file_hashes(root), before)
  expect_false(dir.exists(file.path(root, "archive")))
  expect_false(any(startsWith(list.files(root, all.files = TRUE), ".ffiec-stage-")))
})

test_that("a single large batch spans row groups and the last batch is flushed", {
  path <- tempfile(fileext = ".parquet")
  withr::defer(unlink(path))
  input <- tibble::tibble(value = 1:6)
  stream <- .parquet_stream(path, input[0, ], list(ffiec_table = "test"), 2L)
  stream$append(input[1:5, ])
  stream$append(input[6, ])
  stream$flush()
  stream$close()
  expect_identical(arrow::read_parquet(path), input)
  expect_equal(arrow::ParquetFileReader$create(path)$num_row_groups, 4L)
})

test_that("the indexed ZIP reader verifies identity, length and CRC", {
  tmp <- withr::local_tempdir()
  files <- list("FI 37 09302026.xbrl.xml" = strrep("abc", 300),
                "FI 38 09302026.xbrl.xml" = "x")
  path <- test_zip(tmp, files, kind = "XBRL")
  entries <- .zip_manifest(path, as.Date("2026-09-30"), "xbrl")$data
  con <- file(path, "rb")
  on.exit(close(con))
  expect_identical(.inflate_filing(con, entries, 1L), .read_member(path, entries, 1L))
  for (i in 2:1) {
    expect_identical(.read_member(path, entries, i, con), .read_member(path, entries, i))
  }
  bad <- entries
  bad$crc[1] <- "00000000"
  expect_error(.read_member(path, bad, 1L, con), "integrity check")
  bad <- entries
  bad$uncompressed_size[1] <- bad$uncompressed_size[1] + 1
  expect_error(.read_member(path, bad, 1L, con), "integrity check")
  bad <- entries
  bad$filename[1] <- "FI 39 09302026.xbrl.xml"
  expect_error(.read_member(path, bad, 1L, con), "name mismatch")
  bad <- entries
  bad$offset[1] <- 1
  expect_error(.read_member(path, bad, 1L, con), "Invalid ZIP header")
})

test_that("TSV batches preserve sparse facts and check keys across schedules", {
  tmp <- withr::local_tempdir()
  open_stream <- .parquet_stream
  testthat::local_mocked_bindings(.parquet_stream = function(path, prototype, metadata, ...) {
    open_stream(path, prototype, metadata, batch_size = 2L)
  })
  files <- c(test_members(), list(
    "FFIEC CDR Call Schedule RC 09302026.txt" = c(
      '"IDRSSD"\tRCON2170\tRCON3561\tRIAD9106\tRCON6979\tRCON8678\t',
      "\tAssets\tCount\tWhen\tFlag\tText\t",
      "37\t999\t2\t20260930\ttrue\tbank\t",
      "38\t0\t0\t\tfalse\t\t",
      "39\tCONF\t\t\t\t\t",
      "40\t10\t\t\t\t\t"
    ),
    "FFIEC CDR Call Schedule RI 09302026.txt" = c(
      '"IDRSSD"\tRCON2170\tRCON7204\t',
      "\tAssets\tRatio\t",
      "38\t0\t\t", "39\t45\t\t", "41\t95\t\t"
    )
  ))
  build <- function() {
    zip <- test_zip(tmp, files)
    ffiec_process(zip, data_dir = tmp, create_item_pqs = FALSE, archive = TRUE)
  }
  log <- build()
  root <- file.path(tmp, "ffiec")
  parquet <- function(type) file.path(root, paste0("ffiec_", type, "_20260930.parquet"))
  read <- function(type) arrow::read_parquet(parquet(type))
  expect_equal(log$kind, c("por", "rc", "rcr", "ri"))
  expect_gt(arrow::ParquetFileReader$create(parquet("float"))$num_row_groups, 1L)
  data <- read("float")
  assets <- data[data$item == "RCON2170", ]
  expect_identical(assets$IDRSSD[order(assets$IDRSSD)], 37:41)
  expect_identical(assets$value[order(assets$IDRSSD)], c(999, 0, 45, 10, 95))
  expect_false("RCON7204" %in% data$item)
  index <- read("schedules")
  expect_true("RCON7204" %in% index$item)
  expect_identical(index$schedule[[match("RCON2170", index$item)]], c("rc", "rcr", "ri"))
  expect_identical(read("int")$value, c(2L, 0L))
  expect_equal(read("date")$value, as.Date("2026-09-30"))
  expect_identical(read("bool")$value, c(TRUE, FALSE))
  expect_identical(read("str")$value, "bank")
  before <- file_hashes(root)
  files[[4]][3] <- "38\t100\t\t"
  expect_error(build(), "Conflicting values across schedules for RCON2170, IDRSSD 38")
  expect_identical(file_hashes(root), before)
  expect_false(dir.exists(file.path(root, "archive")))
  expect_false(any(startsWith(list.files(root, all.files = TRUE), ".ffiec-stage-")))
})

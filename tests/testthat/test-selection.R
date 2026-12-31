multipart_members <- function() {
  # Deliberately store part 2 before part 1 and leave a second schedule.
  c(test_members(), list(
    "FFIEC CDR Call Schedule RC 09302026(2 of 2).txt" = c(
      '"IDRSSD"\tRCON3561\t', "\tCount\t", "37\t5\t"
    ),
    "FFIEC CDR Call Schedule RC 09302026(1 of 2).txt" = c(
      '"IDRSSD"\tRCON2170\t', "\tAssets\t", "37\t999\t"
    )
  ))
}

test_that("selected multipart data and archives stay separate from full quarters", {
  root <- withr::local_tempdir()
  path <- test_zip(root, multipart_members())
  test_receipt(path)
  build <- function(schedules = NULL) {
    ffiec_process(path, data_dir = root, schedules = schedules,
                  archive = TRUE, keep_process_data = TRUE)
  }
  build()
  full <- file.path(root, "ffiec")
  before <- file_hashes(full)
  log <- build(c("RC", "por", "rc"))
  subset <- file.path(full, "subsets", "por+rc")
  expect_identical(normalizePath(attr(log, "out_dir")), normalizePath(subset))
  expect_equal(log$kind, c("por", "rc"))
  expect_equal(log$n_parts, c(1L, 2L))
  expect_equal(log$inner_files[[2]], rev(names(multipart_members())[3:4]))
  expect_equal(length(file_hashes(subset)), 10L)
  expect_equal(nrow(ffiec_list_pqs(root, schedules = c("POR", "RC"))), 7L)
  expect_equal(nrow(ffiec_list_pqs(root)), 7L)
  meta <- ffiec_file_metadata(file.path(subset, "ffiec_float_20260930.parquet"))
  expect_equal(meta$ffiec_schedules, "por,rc")
  report <- check_ffiec("20260930", root, schedules = c("POR", "rc"))
  expect_identical(report, local_ffiec_periods(root, schedules = c("rc", "por")))
  expect_true(report$complete)
  expect_equal(report$provenance, "consistent")
  expect_equal(report$content_sha256, check_ffiec("20260930", root)$content_sha256)
  expect_equal(report$sha256, .file_hash(path))
  expect_equal(report$call_updated, as.Date("2026-12-15"))
  index <- arrow::read_parquet(file.path(subset, "ffiec_schedules_20260930.parquet"))
  expect_setequal(index$item, c("RCON2170", "RCON3561"))
  expect_equal(unique(unlist(index$schedule)), "rc")
  build(c("por", "rc"))
  expect_identical(file_hashes(full), before)
  expect_false(dir.exists(file.path(full, "archive")))
  archived <- list.files(file.path(subset, "archive"), recursive = TRUE)
  expect_equal(sum(grepl("_20260930[.]parquet$", archived)), 7L)
})

test_that("roster and schedule selections work independently of unselected data", {
  root <- withr::local_tempdir()
  files <- multipart_members()
  files[[2]] <- "Unparseable schedule"
  path <- test_zip(root, files)
  selected <- function(s) {
    ffiec_process(path, data_dir = root, schema = NULL, schedules = s,
                  create_item_pqs = FALSE)
  }
  expect_equal(selected("POR")$kind, "por")
  expect_equal(selected("rc")$kind, "rc")
  expect_equal(ffiec_list_pqs(root, NULL, schedules = "por")$schedule, "por")
  expect_equal(nrow(ffiec_list_pqs(root, NULL)), 0L)
  expect_equal(nrow(local_ffiec_periods(root, NULL)), 0L)
  for (s in c("POR", "RC")) {
    report <- check_ffiec("20260930", root, NULL, schedules = s)
    expect_true(report$complete)
    expect_equal(report$n_tables, if (s == "POR") 1L else 6L)
    expect_equal(report$provenance, "consistent")
    expect_equal(report$sha256, .file_hash(path))
    expect_true(is.na(report$content_sha256))
  }
  # Simulate incorrect sizes on unselected members. The CRC pass must
  # only open and validate the selected parts.
  manifest <- .zip_manifest(path, as.Date("2026-09-30"), "tsv", "rc")
  manifest$entries$uncompressed_size[1:2] <- 0
  expect_null(.content_hash(path, manifest))
  manifest$entries$uncompressed_size[3] <- 0
  expect_error(.content_hash(path, manifest), "integrity check failed")

  # Losing a part must leave the previous selection intact.
  before <- file_hashes(file.path(root, "subsets", "rc"))
  test_zip(root, files[-3])
  expect_error(selected("rc"), "Invalid multipart")
  expect_identical(file_hashes(file.path(root, "subsets", "rc")), before)
  expect_equal(selected("por")$kind, "por")
})

test_that("scans, filename lookups and key checks use the same subset", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("tidyr")
  root <- withr::local_tempdir()
  path <- test_zip(root, multipart_members())
  ffiec_process(path, data_dir = root, schedules = "RC", create_item_pqs = FALSE)
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  facts <- ffiec_scan_pqs(con, "ffiec_float", data_dir = root, schedules = "rc")
  expect_equal(dplyr::collect(facts)$value, 999)
  by_name <- ffiec_scan_pqs(con, pq_file = "ffiec_int_*.parquet",
                            data_dir = root, schedules = "RC")
  expect_equal(dplyr::collect(by_name)$value, 5L)
  check <- ffiec_check_pq_keys(con, "ffiec_float", c("IDRSSD", "date", "item"),
                               data_dir = root, schedules = "RC")
  expect_true(check$ok)
  expect_error(ffiec_scan_pqs(con, "por", data_dir = root, schedules = "RC"),
               "No parquet files")
  expect_error(ffiec_scan_pqs(con, "ffiec_float", data_dir = root),
               "No parquet files")
})

test_that("invalid or missing selections never fall back to a full conversion", {
  root <- withr::local_tempdir()
  path <- test_zip(root, test_members())
  build <- function(s) ffiec_process(path, data_dir = root, schedules = s)
  for (s in list("", character(), NA_character_, "RC/RI", "../", 1L)) {
    expect_error(build(s), "Invalid schedule selection")
    expect_error(ffiec_list_pqs(root, schedules = s), "Invalid schedule selection")
    expect_error(local_ffiec_periods(root, schedules = s), "Invalid schedule selection")
  }
  expect_error(build(c("RI", "RCR")), "Missing schedule ri for 2026-09-30")
  expect_error(local_ffiec_periods(root, format = "xbrl", schedules = "rc"),
               "only to TSV")
  expect_false(dir.exists(file.path(root, "ffiec")))
})

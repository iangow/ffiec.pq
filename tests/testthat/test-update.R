# Mock only the boundary with Python. Use real ZIPs, receipts and Parquet.
local_collector <- function(root, env = parent.frame()) {
  mock <- new.env(parent = emptyenv())
  mock$release <- as.Date("2026-12-15")
  mock$days <- "20260930"
  mock$zip <- test_zip(root, test_members())
  mock$fetches <- character()
  mock$listings <- 0L
  request <- function(period = NULL, format = NULL, path = NULL) {
    if (is.null(period)) {
      mock$listings <- mock$listings + 1L
      return(list(dates = mock$days, call_updated = mock$release))
    }
    mock$fetches <- c(mock$fetches, basename(path))
    if (is.null(mock$zip)) stop("Interrupted transfer")
    stopifnot(file.copy(mock$zip, path))
    list(call_updated = mock$release)
  }
  testthat::local_mocked_bindings(.collector_request = request, .env = env)
  mock
}

test_that("listings, individual downloads and offline cache hits share the same names", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  mock$days <- c("20260630", "20260930", "20260630")
  dates <- available_ffiec()
  expect_equal(dates$date, as.Date(c("2026-09-30", "2026-06-30")))
  expect_equal(dates$call_updated, rep(mock$release, 2))
  path <- download_ffiec_file(dates$date[1], root)
  expect_equal(basename(path), "FFIEC CDR Call Bulk All Schedules 09302026.zip")
  expect_identical(path, download_ffiec_file("20260930", dirname(path), NULL))
  expect_length(mock$fetches, 1L)
  info <- cached_ffiec(root, verify = TRUE)
  expect_equal(info$status, "verified")
  expect_equal(info$call_updated, mock$release)
  expect_identical(info$sha256, .file_hash(mock$zip))
  before <- .file_hash(paste0(path, ".dcf"))
  mock$zip <- test_zip(root, test_members(), token = "06302026")
  expect_error(download_ffiec_file("20260630", root), "Unexpected member")
  expect_false(any(grepl("06302026", list.files(dirname(path)))))
  writeLines("not a ZIP", mock$zip)
  expect_error(download_ffiec_file("20260930", root, force = TRUE))
  mock$zip <- NULL
  expect_error(download_ffiec_file("20260930", root, force = TRUE), "Interrupted")
  expect_identical(.file_hash(paste0(path, ".dcf")), before)
  expect_identical(.file_hash(path), info$sha256)
  expect_false(any(grepl("stage", list.files(dirname(path), all.files = TRUE))))
  mock$days <- character()
  expect_error(available_ffiec(), "No FFIEC")
  mock$days <- "20260929"
  expect_error(available_ffiec(), "quarter end")
})

test_that("updates preview, reuse, refresh and archive one quarter at a time", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  raw <- file.path(root, "raw")
  out <- file.path(root, "pq")
  update <- function(...) update_ffiec(out, raw, ...)
  first <- update(dry_run = TRUE)
  expect_identical(first, tibble::tibble(
    date = as.Date("2026-09-30"), format = "tsv", call_updated = mock$release,
    reason = "missing", download = TRUE, rebuild = TRUE
  ))
  expect_false(dir.exists(raw) || dir.exists(out))
  expect_length(mock$fetches, 0L)
  expect_identical(update(), first)
  pq <- file.path(out, "ffiec")
  before <- file_hashes(pq)
  expect_false("ffiec_process_data.parquet" %in% names(before))
  cache <- cached_ffiec(raw, verify = TRUE)
  report <- check_ffiec("20260930", out)
  expect_equal(cache$sha256, report$sha256)
  expect_equal(cache$content_sha256, report$content_sha256)
  expect_identical(update(), first[0, ])
  expect_length(mock$fetches, 1L)
  expect_identical(update(dry_run = TRUE), first[0, ])

  mock$release <- mock$release + 1
  preview <- update(dry_run = TRUE)
  expect_equal(preview$reason, "refresh")
  expect_true(preview$download)
  expect_true(is.na(preview$rebuild))
  expect_length(mock$fetches, 1L)
  expect_false(update()$rebuild)
  expect_equal(cached_ffiec(raw)$call_updated, mock$release)
  archive <- file.path(raw, "ffiec", "archive")
  expect_false(dir.exists(archive))
  expect_identical(file_hashes(pq), before)

  # New ZIP bytes but identical uncompressed data.
  mock$zip <- test_zip(root, c(test_members(), list("Readme.txt" = "new")))
  result <- update(force_download = TRUE)
  expect_true(result$download)
  expect_false(result$rebuild)
  expect_equal(result$reason, "force_download")
  expect_identical(file_hashes(pq), before)
  expect_false(dir.exists(file.path(pq, "archive")))
  expect_equal(length(list.files(archive, recursive = TRUE)), 2L)
  expect_identical(update(), first[0, ])

  mock$release <- mock$release + 1
  mock$zip <- test_zip(root, test_members("3.7%"))
  changed <- update()
  expect_true(changed$download && changed$rebuild)
  expect_equal(length(list.files(archive, recursive = TRUE)), 4L)
  previous <- list.files(file.path(pq, "archive"), full.names = TRUE, recursive = TRUE)
  expect_length(previous, 7L)
  expect_identical(unname(vapply(previous, .file_hash, "")),
                   unname(before[basename(previous)]))
  expect_true(check_ffiec("20260930", out)$sha256 == .file_hash(mock$zip))
  expect_identical(update(), first[0, ])
})

test_that("the six-year window precedes filtering and older gaps are still filled", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  days <- seq(as.Date("2020-10-01"), by = "3 months", length.out = 25L) - 1
  mock$days <- format(days, "%Y%m%d")
  pq <- file.path(root, "pq")
  folder <- file.path(pq, "subsets", "por")
  dir.create(folder, recursive = TRUE)
  for (day in mock$days) {
    arrow::write_parquet(data.frame(x = 1), file.path(folder, paste0("por_", day, ".parquet")))
  }
  preview <- function(...) {
    update_ffiec(pq, file.path(root, "raw"), NULL, schedules = "por", dry_run = TRUE, ...)
  }
  plan <- preview()
  expect_identical(plan$date, rev(days[-1]))
  expect_true(all(plan$reason == "unknown_provenance"))
  expect_equal(nrow(preview(periods = days[1])), 0L)
  expect_identical(preview(refresh = "all")$date, rev(days))
  expect_equal(nrow(preview(refresh = 0)), 0L)
  expect_identical(preview(refresh = 1)$date, days[25])
  unlink(file.path(folder, paste0("por_", mock$days[1], ".parquet")))
  expect_identical(preview(refresh = 0)$date, days[1])
  expect_equal(nrow(preview()), 25L)
  expect_error(preview(periods = c(days[1], as.Date("2012-03-31"))), "unavailable")
  expect_length(mock$fetches, 0L)
})

test_that("offline updates handle manual ZIPs, subsets and changes without Python", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  out <- file.path(root, "out")
  update <- function(...) {
    update_ffiec(out, root, schema = NULL, offline = TRUE, schedules = "RCR", ...)
  }
  expect_true(update()$rebuild)
  expect_equal(nrow(update()), 0L)
  expect_equal(nrow(local_ffiec_periods(out, NULL)), 0L)
  expect_true(check_ffiec("20260930", out, NULL, schedules = "rcr")$complete)
  test_zip(root, test_members("4%"))
  expect_equal(update()$reason, "source_changed")
  expect_equal(update(force_rebuild = TRUE, archive = FALSE)$reason, "force_rebuild")
  pq <- file.path(out, "subsets", "rcr")
  before <- file_hashes(pq)
  writeLines("corrupt", mock$zip)
  expect_error(update(), "Cannot use cached ZIP offline")
  expect_identical(file_hashes(pq), before)
  expect_equal(mock$listings, 0L)
  expect_length(mock$fetches, 0L)
})

test_that("the updater repairs a bad ZIP or an incomplete build and resumes after failure", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  raw <- file.path(root, "raw")
  out <- file.path(root, "pq")
  update <- function(...) update_ffiec(out, raw, archive = FALSE, ...)
  update()
  path <- cached_ffiec(raw)$zipfile
  pq <- file.path(out, "ffiec")
  before <- file_hashes(pq)
  writeBin(base::raw(file.size(path)), path)
  expect_error(download_ffiec_file("20260930", raw))
  repaired <- update()
  expect_equal(repaired$reason, "invalid_zip")
  expect_true(repaired$download && !repaired$rebuild)
  expect_identical(file_hashes(pq), before)
  writeLines("broken", file.path(pq, "por_20260930.parquet"))
  repaired <- update()
  expect_equal(repaired$reason, "incomplete")
  expect_true(repaired$rebuild && !repaired$download)
  expect_equal(check_ffiec("20260930", out)$provenance, "consistent")
  before <- file_hashes(pq)

  mock$release <- mock$release + 1
  mock$zip <- test_zip(root, test_members("bad%"))
  expect_error(update(), "Invalid percentage")
  expect_identical(file_hashes(pq), before)
  expect_identical(cached_ffiec(raw)$call_updated, mock$release)
  retry <- update(dry_run = TRUE)
  expect_equal(retry$reason, "source_changed")
  expect_true(retry$rebuild && !retry$download)
  mock$zip <- test_zip(root, test_members("5%"))
  expect_true(update(force_download = TRUE)$rebuild)
  expect_false(dir.exists(file.path(pq, "archive")))
  expect_false(dir.exists(file.path(raw, "ffiec", "archive")))
  mock$release <- as.Date(NA_character_)
  expect_false(update()$rebuild)
  expect_equal(update(dry_run = TRUE)$reason, "refresh")
})

test_that("a multi-quarter retry skips finished quarters", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  mock$days <- c("20260930", "20260630")
  raw <- file.path(root, "raw")
  out <- file.path(root, "pq")
  update <- function(...) update_ffiec(out, raw, schedules = "por", ...)
  expect_error(update(), "Unexpected member")
  expect_equal(local_ffiec_periods(out, schedules = "por")$date, as.Date("2026-09-30"))
  files <- test_members()
  names(files) <- sub("09302026", "06302026", names(files), fixed = TRUE)
  mock$zip <- test_zip(root, files, token = "06302026")
  expect_equal(update()$date, as.Date("2026-06-30"))
  expect_equal(nrow(update()), 0L)
  expect_identical(mock$fetches, paste0(
    "FFIEC CDR Call Bulk All Schedules ",
    c("09302026", "06302026", "06302026"), ".zip"
  ))
})

test_that("XBRL uses a separate cache, receipt and output table", {
  skip_if_not_installed("xml2")
  skip_if_not_installed("tidyr")
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  xml <- paste0(
    '<xbrl xmlns:cc="urn:cc"><cc:RCON2170 contextRef="CI_37_2026-09-30" ',
    'unitRef="USD" decimals="0">23</cc:RCON2170></xbrl>'
  )
  mock$zip <- test_zip(root, list("FFIEC CDR Call FI 37(ID RSSD) 09302026.xbrl.xml" = xml),
                       kind = "XBRL")
  raw <- file.path(root, "raw")
  out <- file.path(root, "pq")
  result <- update_ffiec(out, raw, format = "xbrl")
  expect_true(result$rebuild && result$download)
  expect_equal(nrow(update_ffiec(out, raw, format = "xbrl", offline = TRUE)), 0L)
  expect_equal(nrow(local_ffiec_periods(out)), 0L)
  expect_equal(cached_ffiec(raw, format = "xbrl", verify = TRUE)$status, "verified")
  expect_equal(mock$fetches, "FFIEC CDR Call Bulk XBRL 09302026.zip")
})

test_that("invalid settings fail before discovery or writes", {
  root <- withr::local_tempdir()
  mock <- local_collector(root)
  update <- function(...) update_ffiec(root, root, ...)
  expect_error(update(periods = character()), "quarter ends")
  expect_error(update(periods = "2026-09-29"), "quarter end")
  expect_error(update(format = "csv"), "tsv")
  expect_error(update(format = "xbrl", schedules = "rc"), "only to TSV")
  for (x in list(TRUE, -1, 1.5, NA_real_, Inf, "old", integer(), 1:2)) {
    expect_error(update(refresh = x), "refresh")
  }
  expect_error(update(offline = TRUE, force_download = TRUE), "offline")
  expect_error(update(offline = TRUE), "No cached")
  expect_error(update(dry_run = NA), "dry_run")
  expect_error(download_ffiec_file("20260930", root, format = 1), "tsv")
  expect_error(download_ffiec_file("20260930", root, force = NA), "force")
  expect_equal(mock$listings, 0L)
  expect_length(mock$fetches, 0L)
  expect_false(dir.exists(file.path(root, "ffiec")))
})

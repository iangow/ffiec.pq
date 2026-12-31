test_that("standalone conversion stages seven typed tables and embeds provenance", {
  tmp <- withr::local_tempdir()
  path <- test_zip(tmp, test_members())
  test_receipt(path)
  root <- file.path(tmp, "ffiec")
  build <- function() {
    ffiec_process(path, data_dir = tmp, archive = TRUE,
                  create_item_pqs = FALSE, keep_process_data = TRUE)
  }
  log <- build()
  expect_true(all(log$ok))
  expect_true(all(file.exists(file.path(root, log$parquet))))
  expect_false(dir.exists(file.path(root, "archive")))
  report <- check_ffiec("20260930", tmp)
  expect_equal(report$n_tables, 7L)
  expect_equal(report$provenance, "consistent")
  expect_equal(report$sha256, .file_hash(path))
  expect_equal(report$call_updated, as.Date("2026-12-15"))
  expect_equal(report$downloaded_at_utc, "2026-12-31T10:20:30.000123Z")
  facts <- arrow::read_parquet(file.path(root, "ffiec_float_20260930.parquet"))
  expect_equal(facts$value[match(c("RCFALE89", "RCFALE90"), facts$item)],
               c(0.0075, 0.028921))
  txt <- arrow::read_parquet(file.path(root, "ffiec_str_20260930.parquet"))
  expect_equal(nrow(txt), 0L)
  expect_type(txt$value, "character")
  log_meta <- ffiec_file_metadata(file.path(root, "ffiec_process_data.parquet"))
  sources <- jsonlite::fromJSON(log_meta$ffiec_sources)
  expect_equal(sources$ffiec_source_sha256, report$sha256)

  before <- file_hashes(root)
  test_zip(tmp, test_members("3.25%"))
  build()
  fresh <- check_ffiec("20260930", tmp)
  expect_equal(fresh$provenance, "consistent")
  expect_true(is.na(fresh$downloaded_at_utc))
  expect_false(identical(fresh$sha256, report$sha256))
  archive <- file.path(root, "archive")
  files <- list.files(archive, recursive = TRUE, full.names = TRUE)
  expect_equal(length(files), 8L)
  expect_equal(unname(vapply(files, .file_hash, "")), unname(before[basename(files)]))
  prior <- files[basename(files) == "por_20260930.parquet"]
  expect_identical(check_ffiec("20260930", dirname(prior), schema = NULL), report)
  file.copy(prior, root, overwrite = TRUE)
  mixed <- check_ffiec("20260930", tmp)
  expect_true(mixed$complete)
  expect_equal(mixed$provenance, "inconsistent")
  expect_true(is.na(mixed$sha256))
  expect_equal(nrow(ffiec_list_pqs(tmp)), 7L)
})

test_that("invalid columns and pure item values cannot replace a quarter", {
  tmp <- withr::local_tempdir()
  build <- function(files) {
    path <- test_zip(tmp, files)
    ffiec_process(path, data_dir = tmp, create_item_pqs = FALSE)
  }
  build(test_members())
  root <- file.path(tmp, "ffiec")
  before <- file_hashes(root)
  expect_error(build(test_members("2x%")), "Invalid percentage")
  expect_error(build(test_members("bad")), "Invalid ratio")
  bad <- test_members()
  bad[[2]][1] <- sub("RCFALE90", "RCFALE89", bad[[2]][1])
  expect_error(build(bad), "Invalid column names")
  expect_identical(file_hashes(root), before)
})

test_that("late POR failure leaves prior outputs alone", {
  tmp <- withr::local_tempdir()
  path <- test_zip(tmp, test_members())
  build <- function() {
    ffiec_process(path, data_dir = tmp, create_item_pqs = FALSE)
  }
  build()
  root <- file.path(tmp, "ffiec")
  before <- file_hashes(root)
  bad <- test_members("4%")
  bad[[1]] <- c(bad[[1]], bad[[1]][2])
  test_zip(tmp, bad)
  expect_error(build(), "duplicate IDRSSD")
  bad[[1]][2] <- sub("^37", "invalid", bad[[1]][2])
  test_zip(tmp, bad)
  expect_error(suppressWarnings(build()), "Unresolved parsing problems")
  bad[[1]] <- bad[[1]][1]
  test_zip(tmp, bad)
  expect_error(build(), "No bank records")
  expect_identical(file_hashes(root), before)
  expect_false(any(grepl("^.ffiec-stage-", list.files(root, all.files = TRUE))))
})

test_that("mid-install errors restore old files and remove new ones", {
  for (archive in c(TRUE, FALSE)) {
    root <- withr::local_tempdir()
    stage <- .new_stage(root)
    files <- c("a.parquet", "b.parquet", "c.parquet")
    for (name in files) {
      arrow::write_parquet(data.frame(x = 2), file.path(stage, name))
    }
    arrow::write_parquet(data.frame(x = 1), file.path(root, files[1]))
    before <- file_hashes(root)
    fail <- function(src, dest) {
      if (basename(src) == "c.parquet") stop("simulated install failure")
      file.rename(src, dest)
    }
    expect_error(.publish(stage, files, archive, replace = fail), "simulated")
    expect_identical(file_hashes(root), before)
    expect_length(list.files(file.path(root, "archive")), 0L)
  }
})

test_that("XBRL metadata, archive and context validation use the quarter end", {
  skip_if_not_installed("xml2")
  skip_if_not_installed("tidyr")
  tmp <- withr::local_tempdir()
  build <- function(value, day = "2026-09-30") {
    xml <- sprintf(paste0(
      '<xbrl xmlns:cc="urn:cc"><cc:RCON2170 contextRef="CI_37_%s" ',
      'unitRef="USD" decimals="0">%s</cc:RCON2170></xbrl>'
    ), day, value)
    path <- test_zip(tmp, list("FFIEC CDR Call FI 37(ID RSSD) 09302026.xbrl.xml" = xml),
                     kind = "XBRL")
    ffiec_process_xbrls(path, data_dir = tmp, archive = TRUE, prefix = "test_")
  }
  build(1)
  build(2)
  report <- check_ffiec("20260930", tmp, format = "xbrl", prefix = "test_")
  expect_equal(report$provenance, "consistent")
  expect_equal(report$n_tables, 1L)
  expect_equal(cached_ffiec(tmp, NULL, "xbrl", TRUE)$sha256, report$sha256)
  expect_error(build(3, "2026-06-30"), "Invalid or missing")
  root <- file.path(tmp, "ffiec")
  old <- list.files(file.path(root, "archive"), full.names = TRUE, recursive = TRUE)
  expect_equal(arrow::read_parquet(old)$value, "1")
  expect_equal(arrow::read_parquet(file.path(root, basename(old)))$value, "2")
})

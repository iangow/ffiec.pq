.check_prefix <- function(prefix) {
  if (!is.character(prefix) || length(prefix) != 1L || is.na(prefix) ||
      grepl("[/\\\\:]", prefix)) stop("Expected a filename prefix without a path.")
}

.new_stage <- function(root) {
  dir.create(root, recursive = TRUE, showWarnings = FALSE)
  path <- tempfile(".ffiec-stage-", tmpdir = root)
  if (!dir.create(path)) stop("Cannot create staging directory in ", root)
  path
}

# Copy all earlier files before changing any destination. Temporary backups
# also protect runs that did not request permanent snapshots.
.snapshot <- function(root, files, archive) {
  path <- tempfile(".ffiec-backup-", tmpdir = root)
  if (!dir.create(path)) stop("Cannot create a backup directory.")
  done <- FALSE
  on.exit(if (!done) unlink(path, recursive = TRUE))
  if (!all(file.copy(files, path, copy.date = TRUE)) ||
      !all(file.size(files) == file.size(file.path(path, basename(files))))) {
    stop("Cannot back up all previous files.")
  }
  if (archive) {
    parent <- file.path(root, "archive")
    dir.create(parent, showWarnings = FALSE)
    stamp <- gsub("[-:.]", "", .utc_now())
    dest <- tempfile(paste0(stamp, "-"), tmpdir = parent)
    if (!file.rename(path, dest)) stop("Cannot save archive in ", parent)
    path <- dest
  }
  done <- TRUE
  path
}

.publish <- function(stage, files, archive, replace = file.rename) {
  root <- dirname(stage)
  src <- file.path(stage, files)
  dest <- file.path(root, files)
  if (anyDuplicated(files) || any(basename(files) != files)) stop("Invalid output names.")
  # Open every new footer before replacing any file, including logs and dictionaries.
  invisible(lapply(src, ffiec_file_metadata))
  lock <- filelock::lock(file.path(root, ".ffiec-pq.lock"))
  on.exit(filelock::unlock(lock), add = TRUE)
  previous <- file.exists(dest)
  if (any(utils::file_test("-L", dest)) ||
      any(previous & !utils::file_test("-f", dest))) {
    stop("Expected regular files at output paths.")
  }
  if (any(previous)) {
    backup <- .snapshot(root, dest[previous], archive)
  } else {
    backup <- NULL
  }
  installed <- integer()
  success <- FALSE
  on.exit({
    if (!success) {
      restored <- vapply(rev(installed), function(i) {
        if (previous[i]) {
          file.rename(file.path(backup, files[i]), dest[i])
        } else {
          file.remove(dest[i])
        }
      }, logical(1))
      if (any(!restored)) {
        warning("Rollback incomplete. Check ", root, " and ", backup)
      } else if (!is.null(backup)) {
        unlink(backup, recursive = TRUE)
      }
    } else if (!archive && !is.null(backup)) {
      unlink(backup, recursive = TRUE)
    }
  }, add = TRUE, after = FALSE)
  for (i in seq_along(files)) {
    suspendInterrupts({
      if (!replace(src[i], dest[i])) stop("Cannot install ", files[i])
      installed <- c(installed, i)
    })
  }
  success <- TRUE
  invisible(NULL)
}

.publish_quarter <- function(stage, zipfile, source, archive, prefix = "") {
  meta <- source$meta
  tables <- .quarter_tables(meta$ffiec_format, source$schedules)
  scope <- .schedule_scope(source$schedules)
  check <- .period_row(stage, source$day, meta$ffiec_format, tables, scope, prefix)
  if (!check$complete || check$provenance != "consistent" ||
      check$sha256 != meta$ffiec_source_sha256) {
    stop("Staged quarter failed validation for ", source$day)
  }
  if (.file_hash(zipfile) != meta$ffiec_source_sha256) {
    stop("ZIP changed during conversion: ", zipfile)
  }
  paths <- paste0(prefix, tables, "_", format(source$day, "%Y%m%d"), ".parquet")
  .publish(stage, paths, archive)
}

.publish_extras <- function(root, items, log, sources, archive) {
  stage <- .new_stage(root)
  on.exit(unlink(stage, recursive = TRUE))
  files <- character()
  if (items) {
    dicts <- ffiec_create_item_pqs(stage, schema = NULL)
    for (name in dicts$base_name) {
      previous <- file.path(root, name)
      if (!file.exists(previous) ||
          .file_hash(previous) != .file_hash(file.path(stage, name))) {
        files <- c(files, name)
      }
    }
  }
  if (!is.null(log)) {
    name <- "ffiec_process_data.parquet"
    meta <- list(
      ffiec_table = "ffiec_process_data", ffiec_writer = "R",
      ffiec_pq_version = as.character(getNamespaceVersion("ffiec.pq")),
      converted_at_utc = .utc_now(),
      ffiec_sources = as.character(jsonlite::toJSON(unname(sources), auto_unbox = TRUE))
    )
    .write_parquet(log, file.path(stage, name), meta)
    files <- c(files, name)
  }
  if (length(files)) .publish(stage, files, archive)
}

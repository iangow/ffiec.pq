#!/usr/bin/env Rscript
# Build the joint website locally. Never download data or update a user's files.
script <- sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[1])
root <- normalizePath(file.path(dirname(script), ".."))
setwd(root)
run <- function(command, args, capture = FALSE) {
  res <- system2(command, shQuote(args), stdout = if (capture) TRUE else "")
  status <- if (capture) attr(res, "status") else res
  if (length(status) && status != 0L) stop(command, " ", toString(args), " failed")
  if (capture) res
}

# Copy only the five inputs used in the guides, including receipts if present.
source_dir <- Sys.getenv("RAW_DATA_DIR")
if (!nzchar(source_dir)) stop("Set RAW_DATA_DIR. See scripts/README.md.")
tokens <- c("09302025", "12312025", "03312026", "06302026", "09302026")
files <- file.path(source_dir, "ffiec",
                   paste0("FFIEC CDR Call Bulk All Schedules ", tokens, ".zip"))
missing <- !file.exists(files) | file.size(files) == 0
if (any(missing)) stop("Missing or empty ZIPs: ", toString(basename(files[missing])))
raw <- file.path(tempdir(), "raw")
pq <- file.path(tempdir(), "pq")
dir.create(file.path(raw, "ffiec"), recursive = TRUE)
receipts <- paste0(files, ".dcf")
stopifnot(all(file.copy(c(files, receipts[file.exists(receipts)]),
                        file.path(raw, "ffiec"))))
venv <- file.path(root, "site", ".venv")
bin <- file.path(venv, if (.Platform$OS.type == "windows") "Scripts" else "bin")
# Prevent a user's .Renviron or .Rprofile from changing the data paths
# or loading a different installation in Quarto's child R processes.
empty <- tempfile()
stopifnot(file.create(empty))
Sys.setenv(R_ENVIRON_USER = empty, R_PROFILE_USER = empty)
Sys.setenv(FFIEC_SITE_BUILD = "1", UV_PROJECT_ENVIRONMENT = venv, RETICULATE_PYTHON = file.path(bin, "python"),
           RAW_DATA_DIR = raw, DATA_DIR = pq, PYTHON_DOTENV_DISABLED = "1",
           MPLBACKEND = "Agg", MPLCONFIGDIR = file.path(venv, ".matplotlib"))
run("uv", c("sync", "--locked"))
# Build the font cache outside the rendered Python chart.
run(file.path(bin, "python"), c("-c", "import matplotlib.pyplot"))

# Install the current checkout privately and take only the Markdown manual
# from pkgdown. The user's installed R package and docs/ are left alone.
pkg <- file.path(tempdir(), "ffiec.pq")
lib <- file.path(tempdir(), "library")
dir.create(lib)
dir.create(pkg)
inputs <- c("DESCRIPTION", "LICENSE", "LICENSE.md", "NAMESPACE", "R", "man", "data")
stopifnot(all(file.copy(inputs, pkg, recursive = TRUE)))
config <- yaml::read_yaml("_pkgdown.yml")
article_names <- unlist(config$articles[[1]]$contents)
config$articles <- config$navbar <- NULL
yaml::write_yaml(config, file.path(pkg, "_pkgdown.yml"))
run(file.path(R.home("bin"), "R"), c("CMD", "INSTALL", "-l", lib, pkg))
.libPaths(c(lib, .libPaths()))
Sys.setenv(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep))
pkgdown::build_site(pkg, install = FALSE, examples = FALSE,
                    preview = FALSE, new_process = FALSE)

# One complete quarter from R and five RC + POR subsets from Python.
# Both languages query the resulting files. A repeat update must do no work.
zip <- file.path(raw, "ffiec", basename(tail(files, 1)))
log <- ffiec.pq::ffiec_process(zip)
stopifnot(all(log$ok))
run(file.path(bin, "python"), "scripts/prepare-examples.py")
stopifnot(nrow(ffiec.pq::update_ffiec(offline = TRUE, schedules = c("RC", "POR"))) == 0L)

setwd("site")
if (file.exists(".quarto/checked")) unlink(".quarto/checked")
for (dir in c("reference", "python")) {
  dir.create(dir, showWarnings = FALSE)
  unlink(list.files(dir, pattern = "[.]qmd$", full.names = TRUE))
}
run(file.path(bin, "quartodoc"), "build")

page <- function(path, title, body, options = NULL) {
  writeLines(c("---", paste("title:", encodeString(title, quote = '"')), options,
               "---", "", body), path)
}
manual <- file.path(pkg, "docs", "reference")
if (!file.exists(file.path(manual, "index.md"))) {
  stop("The R reference needs pkgdown 2.2 or later with Markdown output.")
}
r_files <- list.files(manual, pattern = "[.]md$")
py_files <- list.files("python", pattern = "[.]qmd$")
common <- intersect(tools::file_path_sans_ext(r_files),
                    tools::file_path_sans_ext(py_files))
# pkgdown combines the two inventory functions in one help topic.
common <- union(common, "check_ffiec")
exports <- getNamespaceExports("ffiec.pq")
py_exports <- run(file.path(bin, "python"),
                  c("-c", "import ffiec_pq; print(*ffiec_pq.__all__, sep='\\n')"), TRUE)
stopifnot(all(exports %in% common),
          setequal(py_exports, setdiff(tools::file_path_sans_ext(py_files), "index")))

# Examples show an actual call with the package's argument names.
examples <- yaml::read_yaml("../scripts/calls.yml")
example <- function(name, lang) {
  entry <- examples[[name]]
  if (is.null(entry)) stop("Missing example: ", name)
  code <- entry[[lang]]
  stopifnot(any(grepl(paste0(name, "("), code, fixed = TRUE)))
  fence <- strrep(intToUtf8(96), 3)
  c("", paste("## Example using", name), "", paste0(fence, lang), code, fence, "",
    sprintf("[See the guide](../%s.qmd)", entry$guide))
}
for (file in r_files) {
  text <- readLines(file.path(manual, file))[-1]
  text <- text[!startsWith(text, "if (FALSE) { # \\dontrun{") & text != "} # }"]
  text <- gsub("\\`", "`", text, fixed = TRUE)
  text <- gsub("\\*\\*", "**", text, fixed = TRUE)
  for (topic in c("ffiec_scan_pqs", "ffiec_process")) {
    text <- gsub(paste0("\\[", topic, "()\\]"),
                 paste0("[`", topic, "()`](", topic, ".qmd)"), text, fixed = TRUE)
  }
  text <- gsub(paste0("](", config$url, "reference/"), "](", text, fixed = TRUE)
  text <- gsub("\\]\\(([^/()]+)[.]md\\)", "](\\1.qmd)", text)
  name <- tools::file_path_sans_ext(file)
  target <- file.path("reference", paste0(name, ".qmd"))
  if (name == "index") {
    page(target, "R reference",
         c("Load the package with `library(ffiec.pq)`.", sub("^  : ", "  — ", text),
           "", "[About the R package](ffiec.pq-package.qmd)"))
  } else if (name == "ffiec.pq-package") {
    page(target, "About ffiec.pq", text, "aliases: [ffiec.pq.html]")
  } else {
    text <- sub("^- ([a-z_]+):$", "- **\\1**", text)
    if (name %in% common) {
      text <- c(sprintf("[Python equivalent](../python/%s.qmd)", name), "",
                text, example(name, "r"))
    }
    if (name == "local_ffiec_periods") {
      text <- c(text, "", "[Python check_ffiec](../python/check_ffiec.qmd)",
                example("check_ffiec", "r"))
      page(target, "local_ffiec_periods and check_ffiec (R)", text,
           "aliases: [check_ffiec.html]")
    } else {
      page(target, paste(name, "(R)"), text)
    }
  }
}
for (file in py_files) {
  target <- file.path("python", file)
  name <- tools::file_path_sans_ext(file)
  text <- readLines(target, warn = FALSE)[-1]
  if (name == "index") {
    page(target, "Python reference",
         c(paste("Install [`ffiec-pq` from PyPI](https://pypi.org/project/ffiec-pq/).",
                 "See [Get started](../getting-started.qmd#install) for the download option.",
                 "Import the package with `import ffiec_pq as fp`."), text))
  } else {
    topic <- if (name == "check_ffiec") "local_ffiec_periods" else name
    page(target, paste(name, "(Python)"),
         c(sprintf("[]{#ffiec_pq.%s}", name),
           if (name %in% common) sprintf("[R equivalent](../reference/%s.qmd)", topic), "",
           text, example(name, "python")))
  }
}
authors <- readLines(file.path(pkg, "docs", "authors.md"))
version <- run(file.path(bin, "python"),
               c("-c", "import importlib.metadata as m; print(m.version('ffiec-pq'))"), TRUE)
page("authors.qmd", "Authors and citation",
     c(authors[-1], "", "## Python package", "",
       paste0("Ian D. Gow. [*ffiec-pq*](https://pypi.org/project/ffiec-pq/), version ", version,
              ". [Python reference](python/index.qmd).")))
page("LICENSE-text.qmd", "License", readLines("../LICENSE.md")[-1], "aliases: [LICENSE.html]")

articles <- file.path("../vignettes", article_names)
stopifnot(all(file.copy(c(paste0(articles, ".qmd"), "../vignettes/images",
                           "../vignettes/papers.bib", "../vignettes/jfe.csl"),
                         "articles", recursive = TRUE, overwrite = TRUE)))
run("quarto", "render")
run(file.path(bin, "python"), "../scripts/check-site.py")
stopifnot(file.create(".quarto/checked"))
message("Local site: ", normalizePath("_site/index.html", mustWork = TRUE))

# Keep the original entry point for users building from the repository root.
status <- system2(file.path(R.home("bin"), "Rscript"), "scripts/build-site.R")
if (status != 0L) stop("Local documentation build failed.")

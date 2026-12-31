# Explicit publication of a previously rendered joint site, from the root.
setwd("site")
if (!all(file.exists(c("_site/index.html", "_site/python/index.html",
                       "_site/reference/index.html", ".quarto/checked")))) {
  stop("First run Rscript scripts/build-site.R and review the local site.")
}
status <- system2("quarto", c("publish", "gh-pages", "--no-render"))
if (status != 0L) stop("Quarto publication failed.")

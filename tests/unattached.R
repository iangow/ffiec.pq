# Exercise installed lazy datasets with only a namespace loaded.
stopifnot(!"package:ffiec.pq" %in% search())
out <- tempfile()
dir.create(out)
source("testthat/helper-files.R")
zip <- test_zip(out, test_members())
invisible(ffiec.pq::ffiec_process(zip, data_dir = out))
for (file in c("ffiec_items.parquet", "ffiec_item_details.parquet")) {
  stopifnot(file.exists(file.path(out, "ffiec", file)))
}
unlink(out, recursive = TRUE)

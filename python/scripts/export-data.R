# Run from python/ to refresh the resources shipped in the wheel.
# Use the objects ffiec_process() reads, which differ from inst/extdata.
dest <- "src/ffiec_pq/data"
load("../R/sysdata.rda")

for (name in c("ffiec_items", "ffiec_item_details", "ffiec_schema")) {
  if (name != "ffiec_schema") {
    load(file.path("..", "data", paste0(name, ".rda")))
  }
  arrow::write_parquet(
    get(name), file.path(dest, paste0(name, ".parquet")), compression = "zstd"
  )
}

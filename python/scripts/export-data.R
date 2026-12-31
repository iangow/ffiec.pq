# Run from python/ to refresh the resources shipped in the wheel.
# Use the objects ffiec_process() reads, which differ from inst/extdata.
dest <- "src/ffiec_pq/data"
load("../R/sysdata.rda")

# FFIEC 031, RC-R Part I, 56.a and 56.b. In the June and September 2026
# XBRL filings both have unitRef="PURE" and decimals="6". Follow the
# unit-based mapping in data-raw/ffiec_schema.R until R includes them.
buffers <- c("RCFALE89", "RCFALE90")
missing_buffers <- setdiff(buffers, ffiec_schema$name)
if (length(missing_buffers)) {
  ffiec_schema <- rbind(
    ffiec_schema,
    data.frame(name = missing_buffers, type = "xbrli:pureItemType")
  )
}
stopifnot(all(ffiec_schema$type[match(buffers, ffiec_schema$name)] ==
                "xbrli:pureItemType"))

for (name in c("ffiec_items", "ffiec_item_details", "ffiec_schema")) {
  if (name != "ffiec_schema") {
    load(file.path("..", "data", paste0(name, ".rda")))
  }
  arrow::write_parquet(
    get(name), file.path(dest, paste0(name, ".parquet")), compression = "zstd"
  )
}

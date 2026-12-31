"""Process FFIEC Call Reports and query the results with Polars."""

from ._files import (
    ffiec_data_dir,
    ffiec_list_pqs,
    ffiec_list_zips,
    ffiec_raw_data_dir,
)
from .convert import ffiec_process
from .download import available_ffiec, download_ffiec_file
from .load import ffiec_check_pq_keys, ffiec_pivot, ffiec_scan_pqs
from .xbrl import ffiec_process_xbrls

__all__ = [
    "available_ffiec",
    "download_ffiec_file",
    "ffiec_check_pq_keys",
    "ffiec_data_dir",
    "ffiec_list_pqs",
    "ffiec_list_zips",
    "ffiec_pivot",
    "ffiec_process",
    "ffiec_process_xbrls",
    "ffiec_raw_data_dir",
    "ffiec_scan_pqs",
]

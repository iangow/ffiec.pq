"""Process FFIEC Call Reports and query the results with Polars."""

from ._files import (
    ffiec_data_dir,
    ffiec_list_pqs,
    ffiec_list_zips,
    ffiec_raw_data_dir,
)
from ._provenance import ffiec_file_metadata
from .config import configure, doctor, reset_config
from .convert import ffiec_process
from .download import available_ffiec, download_ffiec_file
from .inventory import cached_ffiec, check_ffiec, local_ffiec_periods
from .load import ffiec_check_pq_keys, ffiec_pivot, ffiec_scan_pqs
from .update import update_ffiec
from .xbrl import ffiec_process_xbrls

__all__ = [
    "available_ffiec",
    "cached_ffiec",
    "check_ffiec",
    "configure",
    "doctor",
    "download_ffiec_file",
    "ffiec_check_pq_keys",
    "ffiec_data_dir",
    "ffiec_file_metadata",
    "ffiec_list_pqs",
    "ffiec_list_zips",
    "ffiec_pivot",
    "ffiec_process",
    "ffiec_process_xbrls",
    "ffiec_raw_data_dir",
    "ffiec_scan_pqs",
    "local_ffiec_periods",
    "reset_config",
    "update_ffiec",
]

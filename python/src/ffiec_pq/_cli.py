"""Command line entry point for local processing and optional downloads."""

import argparse
import csv
import json
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

import polars as pl

from . import (
    available_ffiec,
    download_ffiec_file,
    ffiec_check_pq_keys,
    ffiec_list_pqs,
    ffiec_list_zips,
    ffiec_process,
    ffiec_process_xbrls,
)


def _parser():
    parser = argparse.ArgumentParser(prog="ffiec-pq", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in {
        "available": "List reporting dates from FFIEC",
        "download": "Cache a full ZIP for one quarter",
        "zips": "List local bulk ZIPs",
        "convert": "Convert local ZIPs to Parquet",
        "inventory": "List local Parquet files",
        "check": "Check a table's primary key",
    }.items():
        cmd = commands.add_parser(name, help=help_text)
        cmd.add_argument("--json", action="store_true", help="Emit JSON")
        if name in ("download", "zips", "convert"):
            cmd.add_argument(
                "--raw-data-dir", help="Parent of ffiec/ (RAW_DATA_DIR)"
            )
            cmd.add_argument(
                "--format", choices=["tsv", "xbrl"], default="tsv"
            )
        if name in ("inventory", "convert", "check"):
            cmd.add_argument("--data-dir", help="Parent of ffiec/ (DATA_DIR)")
            cmd.add_argument(
                "--schedule",
                action="append",
                dest="schedules",
                help="Select a TSV subset, e.g. RC (repeatable)",
            )
        if name == "download":
            cmd.add_argument(
                "period", help="Quarter end, YYYY-MM-DD or YYYYMMDD"
            )
            cmd.add_argument(
                "--force", action="store_true", help="Refresh cached ZIP"
            )
        elif name == "convert":
            cmd.add_argument("zipfiles", nargs="*", metavar="ZIP")
            cmd.add_argument(
                "--all",
                action="store_true",
                help="Process all local ZIPs of this format",
            )
        elif name == "check":
            cmd.add_argument("table", help="Table name, e.g. ffiec_float")
            cmd.add_argument("cols", nargs="+", help="Key columns")
    return parser


def _run(args):
    if args.command == "available":
        return available_ffiec()
    if args.command == "download":
        path = download_ffiec_file(
            args.period,
            raw_data_dir=args.raw_data_dir,
            format=args.format,
            force=args.force,
        )
        return {"zipfile": str(path)}
    if args.command == "zips":
        return ffiec_list_zips(args.raw_data_dir, type=args.format)
    if args.command == "inventory":
        return ffiec_list_pqs(
            args.data_dir, all_files=True, schedules=args.schedules
        )
    if args.command == "check":
        result = ffiec_check_pq_keys(
            args.table,
            args.cols,
            data_dir=args.data_dir,
            schedules=args.schedules,
        )
        result["pk_violations"] = result["pk_violations"].to_dicts()
        return result
    if bool(args.zipfiles) == args.all:
        raise ValueError("Specify one or more ZIP paths or --all")
    options = dict(raw_data_dir=args.raw_data_dir, data_dir=args.data_dir)
    if args.format == "xbrl":
        if args.schedules:
            raise ValueError("--schedule applies only to TSV archives")
        return ffiec_process_xbrls(args.zipfiles or None, **options)
    return ffiec_process(
        args.zipfiles or None, schedules=args.schedules, **options
    )


def main(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        result = _run(args)
    except (
        OSError,
        ValueError,
        ImportError,
        BadZipFile,
        ParseError,
        csv.Error,
        pl.exceptions.PolarsError,
    ) as exc:
        parser.error(str(exc))
    if isinstance(result, pl.DataFrame):
        print(result.write_json() if args.json else result)
        return 0
    print(json.dumps(result, default=str) if args.json else result)
    return 0 if result.get("ok", True) else 1

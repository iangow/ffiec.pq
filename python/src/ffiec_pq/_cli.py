"""Command line entry point for local processing and optional downloads."""

import argparse
import csv
import json
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

import polars as pl

from . import (
    available_ffiec,
    cached_ffiec,
    check_ffiec,
    doctor,
    download_ffiec_file,
    ffiec_check_pq_keys,
    ffiec_file_metadata,
    ffiec_list_pqs,
    ffiec_list_zips,
    ffiec_process,
    ffiec_process_xbrls,
    local_ffiec_periods,
    update_ffiec,
)


def _refresh(value):
    return "all" if value == "all" else int(value)


def _parser():
    parser = argparse.ArgumentParser(prog="ffiec-pq", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in {
        "doctor": "Check directory settings and download support offline",
        "available": "List reporting dates from FFIEC",
        "download": "Cache a full ZIP for one quarter",
        "zips": "List local bulk ZIPs",
        "cached": "Inspect local ZIPs and download receipts",
        "periods": "Inspect local quarterly Parquet files",
        "check-period": "Check one quarter for missing or unreadable tables",
        "metadata": "Read FFIEC provenance from a Parquet footer",
        "convert": "Convert local ZIPs to Parquet",
        "update": "Fill gaps and refresh recent quarters",
        "inventory": "List local Parquet files",
        "check": "Check a table's primary key",
    }.items():
        cmd = commands.add_parser(name, help=help_text)
        cmd.add_argument("--json", action="store_true", help="Emit JSON")
        if name in ("download", "convert"):
            cmd.add_argument(
                "--archive",
                action="store_true",
                help="Preserve replaced files",
            )
        if name == "update":
            cmd.add_argument(
                "--period",
                action="append",
                dest="periods",
                help="Limit work to a quarter end, YYYY-MM-DD (repeatable)",
            )
            cmd.add_argument(
                "--refresh",
                type=_refresh,
                default=24,
                metavar="N|all",
                help="Latest N quarters (default 24), all, or 0 for gaps",
            )
            cmd.add_argument(
                "--archive",
                action=argparse.BooleanOptionalAction,
                default=True,
                help="Preserve replaced files (default on)",
            )
            cmd.add_argument(
                "--dry-run",
                action="store_true",
                help="Preview work without downloading ZIPs or writing files",
            )
            cmd.add_argument(
                "--force-download",
                action="store_true",
                help="Fetch every selected ZIP regardless of its receipt",
            )
            cmd.add_argument(
                "--force-rebuild",
                action="store_true",
                help="Reconvert every selected quarter even if unchanged",
            )
            cmd.add_argument(
                "--offline",
                action="store_true",
                help="Use local ZIPs only, without contacting FFIEC",
            )
        if name == "metadata":
            cmd.add_argument("file", help="Parquet path")
        if name == "cached":
            cmd.add_argument(
                "--verify", action="store_true", help="Check ZIPs and hashes"
            )
        if name in ("periods", "check-period"):
            cmd.add_argument(
                "--table",
                action="append",
                dest="tables",
                help="Check a particular output, e.g. por (repeatable)",
            )
            if name == "check-period":
                cmd.add_argument(
                    "period", help="Quarter end, YYYY-MM-DD or YYYYMMDD"
                )
        if name in ("download", "zips", "convert", "cached", "update"):
            cmd.add_argument(
                "--raw-data-dir", help="Parent of ffiec/ (RAW_DATA_DIR)"
            )
        if name in (
            "download",
            "zips",
            "convert",
            "cached",
            "periods",
            "check-period",
            "update",
        ):
            cmd.add_argument(
                "--format", choices=["tsv", "xbrl"], default="tsv"
            )
        if name in (
            "inventory",
            "convert",
            "check",
            "periods",
            "check-period",
            "update",
        ):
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
    if args.command == "doctor":
        return doctor()
    if args.command == "available":
        return available_ffiec()
    if args.command == "download":
        path = download_ffiec_file(
            args.period,
            raw_data_dir=args.raw_data_dir,
            format=args.format,
            force=args.force,
            archive=args.archive,
        )
        return {"zipfile": str(path)}
    if args.command == "update":
        return update_ffiec(
            data_dir=args.data_dir,
            raw_data_dir=args.raw_data_dir,
            format=args.format,
            schedules=args.schedules,
            periods=args.periods,
            refresh=args.refresh,
            archive=args.archive,
            dry_run=args.dry_run,
            force_download=args.force_download,
            force_rebuild=args.force_rebuild,
            offline=args.offline,
            quiet=args.json,
        )
    if args.command == "zips":
        return ffiec_list_zips(args.raw_data_dir, type=args.format)
    if args.command == "metadata":
        return ffiec_file_metadata(args.file)
    if args.command == "cached":
        return cached_ffiec(
            args.raw_data_dir, format=args.format, verify=args.verify
        )
    if args.command in ("periods", "check-period"):
        selection = dict(
            data_dir=args.data_dir,
            format=args.format,
            schedules=args.schedules,
            tables=args.tables,
        )
        if args.command == "periods":
            return local_ffiec_periods(**selection)
        return check_ffiec(args.period, **selection)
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
    options = dict(
        raw_data_dir=args.raw_data_dir,
        data_dir=args.data_dir,
        archive=args.archive,
    )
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
        if args.command == "update" and not args.json:
            with pl.Config(tbl_rows=-1):
                print("No updates needed." if result.is_empty() else result)
        else:
            print(result.write_json() if args.json else result)
        return 0
    if args.command == "doctor" and not args.json:
        print(f"ffiec-pq {result['version']}")
        for name in ("raw_data_dir", "data_dir"):
            path = result[name] or "not configured"
            source = result[name + "_source"]
            print(f"{name.upper()}: {path} ({source})")
            if result[name]:
                exists = result[name + "_ffiec_exists"]
                print("  ffiec/ " + ("exists" if exists else "missing"))
        status = "installed" if result["download_available"] else "missing"
        print(f"ffiec-data-collector: {status}")
        return 0
    print(json.dumps(result, default=str) if args.json else result)
    if args.command == "check-period":
        return (
            0
            if result["complete"] and result["provenance"] != "inconsistent"
            else 1
        )
    return 0 if result.get("ok", True) else 1

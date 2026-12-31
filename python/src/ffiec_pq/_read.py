"""Read FFIEC's unquoted, tab-terminated schedules in bounded batches."""

import csv
import io
import re
import warnings
from datetime import UTC, date, datetime
from functools import cache
from itertools import batched
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as ac
import pyarrow.parquet as pq

from ._files import DATA

TYPES = {
    "float": pa.float64(),
    "int": pa.int32(),
    "str": pa.string(),
    "date": pa.date32(),
    "bool": pa.bool_(),
}
_XBRL = {
    "xbrli:monetaryItemType": "float",
    "ffieci:nonNegativeMonetaryItemType": "float",
    "xbrli:integerItemType": "int",
    "xbrli:nonNegativeIntegerItemType": "int",
    "xbrli:pureItemType": "pure",
    "xbrli:booleanItemType": "bool",
    "xbrli:stringItemType": "str",
}
_BATCH = 2048
_NULL_TEXT = pa.array(["", "CONF"])
_TIMESTAMP = "last_date_time_submission_updated_on"
_IDENTIFIERS = {
    "financial_institution_zip_code",
    "fdic_certificate_number",
    "occ_charter_number",
    "ots_docket_number",
    "primary_aba_routing_number",
}


@cache
def _schema():
    rows = pq.read_table(DATA / "ffiec_schema.parquet").to_pylist()
    types = {r["name"]: _XBRL[r["type"]] for r in rows}
    types.update(
        IDRSSD="int", RCON8678="str", RCON9999="date", RIAD9106="date"
    )
    return types


def kind(item):
    return _schema().get(item, "str")


def header(stream):
    line = stream.readline().decode("utf-8-sig").rstrip("\r\n")
    names = [s.strip().strip('"') for s in line.removesuffix("\t").split("\t")]
    if names[0] != "IDRSSD" or "" in names or len(set(names)) != len(names):
        raise ValueError(f"Invalid column names in {stream.name}")
    return names, line.endswith("\t")


def _records(stream, names, terminated, repairs):
    # A newline without the terminal tab is part of the bank's text.
    pending = []
    for line in stream:
        line = line.removesuffix(b"\n").removesuffix(b"\r")
        if (
            pending
            and line.partition(b"\t")[0].isdigit()
            and line.count(b"\t") >= len(names)
        ):
            raise ValueError(
                f"Unterminated record before next ID in {stream.name}"
            )
        if terminated and not line.endswith(b"\t"):
            pending.append(line)
            continue
        if pending:
            line = b" ".join([*pending, line])
            pending.clear()
            repairs.add("newline-gsub")
        if terminated:
            line = line[:-1]
        if b"\r" in line:
            line = line.replace(b"\r", b" ")
            repairs.add("newline-gsub")
        width = line.count(b"\t") + 1
        if width > len(names) and kind(names[-1]) == "str":
            # As in R, the last text field absorbs ambiguous surplus tabs.
            fields = line.split(b"\t", len(names) - 1)
            fields[-1] = fields[-1].replace(b"\t", b" ")
            line = b"\t".join(fields)
            repairs.add("tab-repair")
        elif width != len(names):
            raise ValueError(
                f"{stream.name}: expected {len(names)} fields, got {width}"
            )
        yield line + b"\n"
    if pending:
        raise ValueError(f"Unterminated record in {stream.name}")


def _dates(values, repairs):
    parsed = []
    for text in values.to_pylist():
        if text in (None, "0", "00000000"):
            parsed.append(None)
            continue
        try:
            if not re.fullmatch(r"\d{8}", text):
                raise ValueError
            parsed.append(date.fromisoformat(text))
        except ValueError:
            repairs.add("coerced-invalid-dates")
            parsed.append(None)
    return pa.array(parsed, type=pa.date32())


def _percentage(text):
    if text is None:
        return None
    # Match readr::parse_number's digit-by-digit rounding before scaling.
    if not re.fullmatch(r"[+-]?\d+(?:\.\d+)?%", text):
        raise ValueError(f"Invalid percentage: {text!r}")
    whole, _, fraction = text[:-1].lstrip("+-").partition(".")
    value = float(whole)
    for position, digit in enumerate(fraction, 1):
        value += int(digit) / 10**position
    return (-value if text.startswith("-") else value) / 100


def _pure(values, item, modes):
    # Units belong to the column, not to a batch. Older files contain ratios.
    flags = pc.ends_with(values, "%")
    percent = pc.any(flags).as_py()
    if percent is not None:
        if (
            pc.all(flags).as_py() != percent
            or modes.setdefault(item, percent) != percent
        ):
            raise ValueError(f"Mixed percentages and ratios for {item}")
    if percent:
        return pa.array(map(_percentage, values.to_pylist()), pa.float64())
    return pc.cast(values, pa.float64())


def batches(z, name, repairs):
    """Yield one typed batch at a time, validating keys across batches."""
    with z.open(name) as stream:
        names, terminated = header(stream)
        if not stream.readline():
            raise ValueError(f"Missing description row in {name}")
        unknown = sorted(set(names) - _schema().keys())
        if unknown:
            warnings.warn(
                f"{name}: unknown items as text: {', '.join(unknown)}",
                stacklevel=2,
            )
        raw = {
            n: pa.string() if kind(n) in ("date", "pure") else TYPES[kind(n)]
            for n in names
        }
        convert = ac.ConvertOptions(
            column_types=raw,
            null_values=["", "CONF"],
            strings_can_be_null=True,
        )
        modes = {}
        seen = set()
        rows = _records(stream, names, terminated, repairs)
        for block in batched(rows, _BATCH):
            data = b"".join(block)
            try:
                table = ac.read_csv(
                    pa.BufferReader(data),
                    read_options=ac.ReadOptions(
                        column_names=names,
                        block_size=len(data) + 1,
                        use_threads=False,
                    ),
                    parse_options=ac.ParseOptions(
                        delimiter="\t",
                        quote_char=False,
                        ignore_empty_lines=False,
                    ),
                    convert_options=convert,
                )
            except pa.ArrowInvalid as exc:
                raise ValueError(f"{name}: {exc}") from exc
            ids = table["IDRSSD"].to_pylist()
            before = len(seen)
            seen.update(ids)
            if None in seen or len(seen) - before != len(block):
                raise ValueError(f"Missing or duplicate IDRSSD in {name}")
            columns = {}
            for n, col in zip(names, table.columns, strict=True):
                values = col.chunk(0)
                if raw[n] == pa.string():
                    values = pc.utf8_trim_whitespace(values)
                    values = pc.if_else(
                        pc.is_in(values, value_set=_NULL_TEXT),
                        None,
                        values,
                    )
                    if kind(n) == "date":
                        values = _dates(values, repairs)
                    elif kind(n) == "pure":
                        values = _pure(values, n, modes)
                columns[n] = values
            yield columns


def _por_name(name):
    name = re.sub("[^a-zA-Z0-9]+", "_", name).strip("_").lower()
    return "IDRSSD" if name == "idrssd" else name


def read_por(z, name, period):
    """Keep identifier zeros and convert Eastern submission times to UTC."""
    eastern = ZoneInfo("America/New_York")
    with z.open(name) as stream:
        rows = csv.reader(
            io.TextIOWrapper(stream, encoding="utf-8-sig"), delimiter="\t"
        )
        names = [_por_name(n) for n in next(rows, [])]
        if not names or names[0] != "IDRSSD" or len(set(names)) != len(names):
            raise ValueError(f"Invalid POR header in {name}")
        columns = {n: [] for n in names}
        seen = set()
        for i, row in enumerate(rows):
            if (
                i == 0
                and row
                and row[0].strip().lower() in ("", "idrssd", "id rssd")
            ):
                continue  # Optional description line.
            if len(row) != len(names):
                raise ValueError(
                    f"Wrong POR row width in {name}, line {i + 2}"
                )
            key = int(row[0])
            if key in seen:
                raise ValueError(f"Duplicate IDRSSD {key} in {name}")
            seen.add(key)
            for n, text in zip(names, row, strict=True):
                value = text.strip()
                if n == "IDRSSD":
                    value = key
                elif value in ("", "NA") or (
                    n in _IDENTIFIERS and value == "0"
                ):
                    value = None
                elif n == _TIMESTAMP:
                    local = datetime.fromisoformat(value).replace(
                        tzinfo=eastern
                    )
                    value = local.astimezone(UTC)
                columns[n].append(value)
    if not seen:
        raise ValueError(f"No bank records in {name}")
    types = {"IDRSSD": pa.int32(), _TIMESTAMP: pa.timestamp("us", "UTC")}
    arrays = {
        n: pa.array(v, types.get(n, pa.string())) for n, v in columns.items()
    }
    arrays["date"] = pa.repeat(pa.scalar(period, pa.date32()), len(seen))
    return pa.table(arrays)

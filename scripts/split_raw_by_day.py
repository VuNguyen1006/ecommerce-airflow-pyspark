"""Split the UCI Online Retail CSV into one raw file per day.

The assignment's ``validate_raw_data`` task expects a raw landing zone that
receives one file per day. The Kaggle dataset is a single ``data.csv``, so
this script simulates that landing zone by splitting it on ``InvoiceDate``:

    data/raw/
        dt=2010-12-01/transactions.csv
        dt=2010-12-02/transactions.csv
        ...
        _manifest.json             # rows per day, written last
        _rejected/transactions.csv # rows whose InvoiceDate cannot be parsed

Design rules:

* Raw stays raw. Rows are copied unchanged (no cleaning, no dedup, no type
  casting). Cleaning is the job of ``scripts/pyspark_clean.py``.
* The output is UTF-8 with LF line endings, so Spark can read it with its
  default encoding (the Kaggle file is ISO-8859-1).
* Days with no transactions get no folder. The DAG decides what a missing
  day means (fail, or skip).
* Idempotent: rerunning replaces each day's file atomically, so a rerun never
  leaves a half-written or duplicated partition.
* Folders and files starting with ``_`` or ``.`` are ignored by Spark, so
  ``spark.read.csv("data/raw")`` only sees the ``dt=`` partitions.

Usage:

    python scripts/split_raw_by_day.py
    python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
    python scripts/split_raw_by_day.py --start-date 2011-12-01 \
        --end-date 2011-12-09
"""

import argparse
import csv
import json
import logging
import os
import shutil
import sys
from collections import Counter
from datetime import date, datetime
from pathlib import Path

EXPECTED_COLUMNS = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]

# Kaggle export first; the others cover re-saved copies of the file.
DATE_FORMATS = (
    "%m/%d/%Y %H:%M",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
)

PARTITION_PREFIX = "dt="
OUTPUT_FILE_NAME = "transactions.csv"
MANIFEST_NAME = "_manifest.json"
REJECTED_DIR = "_rejected"
STAGING_DIR = ".staging"

log = logging.getLogger("split_raw_by_day")


def parse_invoice_day(value):
    """Return the calendar day of an InvoiceDate string, or None if invalid."""
    text = (value or "").strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def partition_dir(output_dir, day):
    """Return the folder of one day's partition, e.g. ``dt=2011-12-09``."""
    return Path(output_dir) / f"{PARTITION_PREFIX}{day.isoformat()}"


class _StagingWriter:
    """Append rows to per-key staging files, keeping one file open at a time.

    The UCI file is almost sorted by date, so one cached handle is enough to
    stay fast without opening hundreds of files at once (Windows limits that).
    """

    def __init__(self, staging_dir, header):
        self.staging_dir = Path(staging_dir)
        self.header = header
        self._key = None
        self._handle = None
        self._writer = None

    def write(self, key, row):
        if key != self._key:
            self._switch(key)
        self._writer.writerow(row)

    def path_for(self, key):
        return self.staging_dir / key / OUTPUT_FILE_NAME

    def _switch(self, key):
        self.close()
        path = self.path_for(key)
        is_new = not path.exists()
        path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = open(path, "a", encoding="utf-8", newline="")
        self._writer = csv.writer(self._handle, lineterminator="\n")
        if is_new:
            self._writer.writerow(self.header)
        self._key = key

    def close(self):
        if self._handle is not None:
            self._handle.close()
        self._key = None
        self._handle = None
        self._writer = None


def _check_header(header):
    missing = [col for col in EXPECTED_COLUMNS if col not in header]
    if missing:
        raise ValueError(
            f"Input is missing columns {missing}; found {header}. "
            "Is this the UCI Online Retail data.csv?"
        )


def _read_header(input_path, encoding):
    """Read and validate the header row; raise ValueError if unusable."""
    with open(input_path, encoding=encoding, newline="") as handle:
        try:
            header = next(csv.reader(handle))
        except StopIteration:
            raise ValueError(f"Input file is empty: {input_path}") from None
    header = [col.strip().lstrip("﻿") for col in header]
    _check_header(header)
    return header


def split_by_day(input_path, output_dir, start_date=None, end_date=None,
                 encoding="ISO-8859-1", clean=False):
    """Split ``input_path`` into daily CSV files under ``output_dir``.

    Args:
        input_path: the Kaggle ``data.csv``.
        output_dir: the raw landing zone, e.g. ``data/raw``.
        start_date, end_date: optional inclusive ``date`` bounds; days outside
            them are not written (useful to land only part of the history).
        encoding: encoding of the input file.
        clean: delete ``output_dir`` before writing.

    Returns:
        The manifest dict that is also written to ``_manifest.json``.
    """
    input_path = Path(input_path)
    output_dir = Path(output_dir)
    if not input_path.is_file():
        raise FileNotFoundError(f"Input file not found: {input_path}")
    if start_date and end_date and start_date > end_date:
        raise ValueError("start_date must not be after end_date")

    # Validate the input before touching the output, so a wrong file run
    # with --clean never wipes an existing landing zone.
    header = _read_header(input_path, encoding)
    date_idx = header.index("InvoiceDate")

    if clean and output_dir.exists():
        log.info("Removing %s (--clean)", output_dir)
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    staging_dir = output_dir / STAGING_DIR
    if staging_dir.exists():
        shutil.rmtree(staging_dir)  # left over from a crashed run

    rows_per_day = Counter()
    rows_read = 0
    rows_rejected = 0
    rows_out_of_range = 0

    with open(input_path, encoding=encoding, newline="") as handle:
        reader = csv.reader(handle)
        next(reader)  # header, already validated

        writer = _StagingWriter(staging_dir, header)
        try:
            for row in reader:
                if not row:
                    continue  # blank line
                rows_read += 1
                day = None
                if len(row) == len(header):
                    day = parse_invoice_day(row[date_idx])
                if day is None:
                    rows_rejected += 1
                    writer.write(REJECTED_DIR, row)
                    continue
                if (start_date and day < start_date) or (
                        end_date and day > end_date):
                    rows_out_of_range += 1
                    continue
                rows_per_day[day] += 1
                writer.write(f"{PARTITION_PREFIX}{day.isoformat()}", row)
        finally:
            writer.close()

    # Move each staged file into place. os.replace is atomic on one disk,
    # so a reader never sees a half-written transactions.csv.
    keys = sorted(f"{PARTITION_PREFIX}{d.isoformat()}" for d in rows_per_day)
    if rows_rejected:
        keys.append(REJECTED_DIR)
    else:
        stale = output_dir / REJECTED_DIR
        if stale.exists():
            shutil.rmtree(stale)
    for key in keys:
        target = output_dir / key / OUTPUT_FILE_NAME
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(writer.path_for(key), target)
    shutil.rmtree(staging_dir, ignore_errors=True)

    days = sorted(rows_per_day)
    manifest = {
        "source_file": input_path.name,
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "start_date": start_date.isoformat() if start_date else None,
        "end_date": end_date.isoformat() if end_date else None,
        "rows_read": rows_read,
        "rows_written": sum(rows_per_day.values()),
        "rows_rejected": rows_rejected,
        "rows_out_of_range": rows_out_of_range,
        "day_count": len(days),
        "first_day": days[0].isoformat() if days else None,
        "last_day": days[-1].isoformat() if days else None,
        "rows_per_day": {d.isoformat(): rows_per_day[d] for d in days},
    }
    # Written last: its presence means the split finished.
    manifest_tmp = output_dir / (MANIFEST_NAME + ".tmp")
    with open(manifest_tmp, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2)
    os.replace(manifest_tmp, output_dir / MANIFEST_NAME)
    return manifest


def _parse_date_arg(value):
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"'{value}' is not a date in YYYY-MM-DD format") from None


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Split UCI Online Retail data.csv into daily raw files.")
    parser.add_argument("--input", default="data/data.csv",
                        help="input CSV (default: data/data.csv)")
    parser.add_argument("--output", default="data/raw",
                        help="raw landing zone (default: data/raw)")
    parser.add_argument("--start-date", type=_parse_date_arg,
                        help="first day to write, YYYY-MM-DD (inclusive)")
    parser.add_argument("--end-date", type=_parse_date_arg,
                        help="last day to write, YYYY-MM-DD (inclusive)")
    parser.add_argument("--encoding", default="ISO-8859-1",
                        help="input encoding (default: ISO-8859-1)")
    parser.add_argument("--clean", action="store_true",
                        help="delete the output folder before writing")
    return parser


def main(argv=None):
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    args = build_arg_parser().parse_args(argv)
    try:
        manifest = split_by_day(args.input, args.output, args.start_date,
                                args.end_date, args.encoding, args.clean)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 1

    log.info("Read %d rows; wrote %d rows into %d daily files (%s to %s)",
             manifest["rows_read"], manifest["rows_written"],
             manifest["day_count"], manifest["first_day"],
             manifest["last_day"])
    if manifest["rows_out_of_range"]:
        log.info("Skipped %d rows outside the date range",
                 manifest["rows_out_of_range"])
    if manifest["rows_rejected"]:
        log.warning("%d rows had an unreadable InvoiceDate; see %s",
                    manifest["rows_rejected"],
                    Path(args.output) / REJECTED_DIR / OUTPUT_FILE_NAME)
    return 0


if __name__ == "__main__":
    sys.exit(main())

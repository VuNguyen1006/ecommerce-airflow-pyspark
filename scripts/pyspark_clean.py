"""Clean raw UCI Online Retail transactions into curated, partitioned Parquet.

This is the ``submit_pyspark_etl`` task of the Airflow DAG. The DAG runs it
once per logical date (``{{ ds }}``)::

    spark-submit scripts/pyspark_clean.py --date 2011-12-09 --data-root /data

For the one-off initial load of the whole history, pass a date range instead
(days with no raw file, e.g. Saturdays, are skipped)::

    spark-submit scripts/pyspark_clean.py \
        --start-date 2010-12-01 --end-date 2011-12-09 --data-root /data

Run from the repository root; ``--data-root`` defaults to ``data``.

Input (written by ``scripts/split_raw_by_day.py``):

    <root>/raw/dt=YYYY-MM-DD/transactions.csv

Output:

    <root>/curated/year=YYYY/month=MM/day=DD/      clean rows (Parquet)
    <root>/audit/rejected/dt=YYYY-MM-DD/           bad rows + reject_reason
    <root>/audit/dq_metrics/dt=YYYY-MM-DD/clean.json   data quality metrics

Design rules:

* Schema enforcement: every column is read as a string with an explicit
  schema (no ``inferSchema``) and the CSV header must match it. Values are
  then cast one by one, so a bad value becomes a reject reason instead of a
  silent null or a crash.
* Every input row ends up in exactly one place, curated or rejected, and
  ``rows_read == rows_clean + rows_rejected`` for every day.
* Idempotent: a rerun replaces only the partitions of the days it processes
  (dynamic partition overwrite). Curated adds ``day=DD`` below the spec's
  ``year=YYYY/month=MM`` because overwriting a month partition with one
  day's data would delete the other days of that month.
* Bad rows are never dropped silently: each one is quarantined with the
  first rule it breaks (``reject_reason``) and counted in the metrics.
* Data quality gate: a day fails if it has no clean row, if more than
  ``--max-format-error-rate`` of its rows are malformed (the file looks
  broken), or if more than ``--max-reject-rate`` are rejected for any reason.
  Then nothing is written and the job exits with 2, so Airflow marks the
  task as failed. Business rejects alone (guests without CustomerID,
  cancellations) are normal: 2% to 88% of a day's rows in 2010-2011.
* The last line on stdout is a one-line JSON summary (a BashOperator pushes
  it to XCom).

Exit codes: 0 success, 1 bad arguments or missing input, 2 data quality gate.
"""

import argparse
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger("pyspark_clean")

RAW_COLUMNS = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]
CORRUPT_COLUMN = "_corrupt_record"

# Raw files are read with every column as a string; casting happens later
# so each failure can be counted. The corrupt-record column catches rows
# with the wrong number of fields.
RAW_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType(), True) for name in RAW_COLUMNS]
    + [T.StructField(CORRUPT_COLUMN, T.StringType(), True)]
)

# The Kaggle export uses "12/1/2010 8:26"; the ISO forms cover re-saved
# copies (the same formats split_raw_by_day.py accepts).
TIMESTAMP_FORMATS = (
    "M/d/yyyy H:mm",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
)

# Prices have at most 3 decimals in this dataset (max 38,970), so money is
# kept as exact decimals instead of floating point.
PRICE_TYPE = T.DecimalType(10, 3)
AMOUNT_TYPE = T.DecimalType(18, 3)

# Stock codes that are not products: postage, fees, manual adjustments,
# discounts, samples, bad debt, gift vouchers. They are not customer spend
# on goods, and a few (AMAZONFEE, M) carry huge amounts that would distort
# RFM and anomaly detection. Codes starting with DCGS are real products.
NON_PRODUCT_CODES = (
    "POST", "DOT", "C2", "M", "D", "S", "B",
    "BANK CHARGES", "AMAZONFEE", "CRUK", "PADS",
)
NON_PRODUCT_PREFIXES = ("GIFT_",)

# Reject reasons, in the order they are checked: a row gets the first one
# that applies, so per-reason counts add up to the number of rejected rows.
MALFORMED_ROW = "malformed_row"
INVALID_INVOICE_DATE = "invalid_invoice_date"
DATE_PARTITION_MISMATCH = "date_partition_mismatch"
MISSING_INVOICE_NO = "missing_invoice_no"
MISSING_CUSTOMER_ID = "missing_customer_id"
INVALID_CUSTOMER_ID = "invalid_customer_id"
CANCELLED_INVOICE = "cancelled_invoice"
ADJUSTMENT_INVOICE = "adjustment_invoice"
MISSING_STOCK_CODE = "missing_stock_code"
INVALID_QUANTITY = "invalid_quantity"
NON_POSITIVE_QUANTITY = "non_positive_quantity"
INVALID_UNIT_PRICE = "invalid_unit_price"
NON_POSITIVE_UNIT_PRICE = "non_positive_unit_price"
NON_PRODUCT_CODE = "non_product_code"
DUPLICATE_ROW = "duplicate_row"

# Format errors mean the file itself is broken (schema drift, corrupted
# export). Every other reason is a business rule: the row is valid data we
# choose not to analyse (guest checkouts, cancellations...). Business rejects
# vary a lot from day to day (2% to 88% of rows in 2010-2011, mostly guests
# without a CustomerID), so the gate is strict on format errors only.
FORMAT_ERROR_REASONS = frozenset({
    MALFORMED_ROW, INVALID_INVOICE_DATE, DATE_PARTITION_MISMATCH,
    MISSING_INVOICE_NO, INVALID_CUSTOMER_ID, MISSING_STOCK_CODE,
    INVALID_QUANTITY, INVALID_UNIT_PRICE,
})

# Columns of the curated dataset (the contract for pyspark_rfm.py and
# pyspark_anomalies.py), followed by the partition columns.
CURATED_COLUMNS = [
    "InvoiceNo",       # string, e.g. "536365"
    "StockCode",       # string, upper case
    "Description",     # string, may be null
    "Quantity",        # int, > 0
    "InvoiceDate",     # timestamp, UK local time stored with session tz UTC
    "InvoiceDay",      # date, calendar day of InvoiceDate (tz independent)
    "UnitPrice",       # decimal(10,3), > 0
    "LineTotal",       # decimal(18,3) = Quantity * UnitPrice
    "CustomerID",      # string of digits, e.g. "17850"
    "Country",         # string
]
PARTITION_COLUMNS = ["year", "month", "day"]

DEFAULT_MAX_FORMAT_ERROR_RATE = 0.01
DEFAULT_MAX_REJECT_RATE = 0.95

EXIT_OK = 0
EXIT_BAD_INPUT = 1
EXIT_DQ_GATE = 2


# ---------------------------------------------------------------------------
# Spark session and paths
# ---------------------------------------------------------------------------

def build_spark(app_name="pyspark_clean"):
    """Create the SparkSession with the settings this job relies on.

    The master URL comes from spark-submit (or defaults to local[*] when the
    script is run with plain ``python``).
    """
    spark = (
        SparkSession.builder.appName(app_name)
        # Bad casts return null (counted as rejects) instead of raising.
        # Spark 4 turns ANSI mode on by default, so set it explicitly.
        .config("spark.sql.ansi.enabled", "false")
        # Unparseable dates return null instead of SparkUpgradeException.
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        # Overwrite only the partitions present in the written data.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # All jobs of the pipeline must use the same session time zone, or
        # InvoiceDate read back from Parquet shifts by the zone offset.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Small daily batch data (~1,700 rows); use 4 shuffle partitions instead of default 200
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .getOrCreate()
    )
    # Keep the Airflow task log readable: Spark warnings + this job's log.
    spark.sparkContext.setLogLevel("WARN")
    return spark


def data_paths(data_root):
    """Return the input and output locations under ``data_root``."""
    return {
        "raw": os.path.join(data_root, "raw"),
        "curated": os.path.join(data_root, "curated"),
        "rejected": os.path.join(data_root, "audit", "rejected"),
        "metrics": os.path.join(data_root, "audit", "dq_metrics"),
    }


def raw_file(raw_dir, day):
    """Path of one day's raw file, e.g. ``raw/dt=2011-12-09/...csv``."""
    return os.path.join(raw_dir, f"dt={day.isoformat()}", "transactions.csv")


def days_between(start, end):
    """Every calendar day from ``start`` to ``end``, both included."""
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def _hadoop_fs(spark, path):
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()), jvm_path


def path_exists(spark, path):
    """True if ``path`` exists (local disk, HDFS or any Hadoop filesystem)."""
    fs, jvm_path = _hadoop_fs(spark, path)
    return fs.exists(jvm_path)


def delete_path(spark, path):
    """Recursively delete ``path`` if it exists."""
    fs, jvm_path = _hadoop_fs(spark, path)
    if fs.exists(jvm_path):
        fs.delete(jvm_path, True)


# ---------------------------------------------------------------------------
# Read
# ---------------------------------------------------------------------------

def read_raw(spark, raw_dir, files):
    """Read raw daily CSV files with the enforced string schema.

    ``basePath`` keeps the ``dt`` folder value as a column, which is used to
    check that every row really belongs to the day of its file.
    """
    return (
        spark.read
        .option("header", "true")
        # Fail if the file header does not match RAW_COLUMNS.
        .option("enforceSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        # split_raw_by_day.py writes Python csv: quotes are escaped by
        # doubling them ("A ""B"" C"), not with a backslash.
        .option("escape", '"')
        .option("basePath", raw_dir)
        .schema(RAW_SCHEMA)
        .csv(files)
        .withColumn("dt", F.col("dt").cast("date"))
    )


# ---------------------------------------------------------------------------
# Transform (pure DataFrame functions, unit tested)
# ---------------------------------------------------------------------------

def _clean_string(column_name):
    """Trim a string column and turn empty strings into null."""
    trimmed = F.trim(F.col(column_name))
    return F.when(trimmed == "", None).otherwise(trimmed)


def _parse_timestamp(column):
    return F.coalesce(*[F.to_timestamp(column, fmt)
                        for fmt in TIMESTAMP_FORMATS])


def _is_non_product(stock_code):
    condition = stock_code.isin(*NON_PRODUCT_CODES)
    for prefix in NON_PRODUCT_PREFIXES:
        condition = condition | stock_code.startswith(prefix)
    return condition


def parse_columns(raw: DataFrame) -> DataFrame:
    """Normalise strings and cast every column to its target type.

    Keeps the raw string columns (prefixed ``raw_``) for the rejected
    output, so the audit trail shows exactly what arrived.
    """
    df = raw
    for name in RAW_COLUMNS:
        df = df.withColumnRenamed(name, f"raw_{name}")

    customer_raw = _clean_string("raw_CustomerID")
    quantity_raw = _clean_string("raw_Quantity")
    price_raw = _clean_string("raw_UnitPrice")

    df = (
        df
        .withColumn("InvoiceNo", F.upper(_clean_string("raw_InvoiceNo")))
        .withColumn("StockCode", F.upper(_clean_string("raw_StockCode")))
        .withColumn("Description", _clean_string("raw_Description"))
        # Whole numbers only: a plain cast would turn "1.5" into 1.
        .withColumn(
            "Quantity",
            F.when(quantity_raw.rlike(r"^[+-]?\d+$"),
                   quantity_raw.cast(T.IntegerType())))
        .withColumn("InvoiceDate",
                    _parse_timestamp(_clean_string("raw_InvoiceDate")))
        .withColumn(
            "UnitPrice",
            F.when(price_raw.rlike(r"^[+-]?(\d+\.?\d*|\.\d+)$"),
                   price_raw.cast(PRICE_TYPE)))
        # Accept "17850" and "17850.0" (re-saved by pandas); store "17850".
        .withColumn(
            "CustomerID",
            F.when(customer_raw.rlike(r"^\d+(\.0+)?$"),
                   F.regexp_extract(customer_raw, r"^(\d+)", 1)))
        .withColumn("Country", _clean_string("raw_Country"))
        .withColumn("InvoiceDay", F.to_date("InvoiceDate"))
        .withColumn(
            "LineTotal",
            (F.col("Quantity") * F.col("UnitPrice")).cast(AMOUNT_TYPE))
        .withColumn("_customer_raw", customer_raw)
    )
    return df


def add_reject_reason(df: DataFrame, keep_non_product=False) -> DataFrame:
    """Add ``reject_reason``: the first rule a row breaks, or null if clean.

    Exact duplicates are found last, among the rows that pass every other
    rule: the first copy stays clean, the others get ``duplicate_row``.
    """
    rules = [
        (F.col(CORRUPT_COLUMN).isNotNull(), MALFORMED_ROW),
        (F.col("InvoiceDate").isNull(), INVALID_INVOICE_DATE),
        (F.col("InvoiceDay") != F.col("dt"), DATE_PARTITION_MISMATCH),
        (F.col("InvoiceNo").isNull(), MISSING_INVOICE_NO),
        (F.col("_customer_raw").isNull(), MISSING_CUSTOMER_ID),
        (F.col("CustomerID").isNull(), INVALID_CUSTOMER_ID),
        # C = cancellation, A = bad-debt adjustment (not a sale).
        (F.col("InvoiceNo").startswith("C"), CANCELLED_INVOICE),
        (F.col("InvoiceNo").startswith("A"), ADJUSTMENT_INVOICE),
        (F.col("StockCode").isNull(), MISSING_STOCK_CODE),
        (F.col("Quantity").isNull(), INVALID_QUANTITY),
        (F.col("Quantity") <= 0, NON_POSITIVE_QUANTITY),
        (F.col("UnitPrice").isNull(), INVALID_UNIT_PRICE),
        (F.col("UnitPrice") <= 0, NON_POSITIVE_UNIT_PRICE),
    ]
    if not keep_non_product:
        rules.append((_is_non_product(F.col("StockCode")), NON_PRODUCT_CODE))

    reason = F.lit(None).cast(T.StringType())
    for condition, name in reversed(rules):
        reason = F.when(condition, F.lit(name)).otherwise(reason)
    df = df.withColumn("reject_reason", reason)

    dedup_window = Window.partitionBy(
        "reject_reason", "InvoiceNo", "StockCode", "Description",
        "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country",
    ).orderBy(F.lit(1))
    return (
        df.withColumn("_copy", F.row_number().over(dedup_window))
        .withColumn(
            "reject_reason",
            F.when(F.col("reject_reason").isNull() & (F.col("_copy") > 1),
                   F.lit(DUPLICATE_ROW))
            .otherwise(F.col("reject_reason")))
        .drop("_copy")
    )


def clean_transactions(raw: DataFrame, keep_non_product=False) -> DataFrame:
    """Raw string rows -> typed rows with a ``reject_reason`` column."""
    return add_reject_reason(parse_columns(raw), keep_non_product)


def curated_rows(classified: DataFrame) -> DataFrame:
    """Clean rows in the curated schema, plus partition columns."""
    return (
        classified.filter(F.col("reject_reason").isNull())
        .select(*CURATED_COLUMNS)
        .withColumn("year", F.date_format("InvoiceDay", "yyyy"))
        .withColumn("month", F.date_format("InvoiceDay", "MM"))
        .withColumn("day", F.date_format("InvoiceDay", "dd"))
    )


def rejected_rows(classified: DataFrame) -> DataFrame:
    """Rejected rows with their raw values, the reason and the ``dt`` day."""
    return (
        classified.filter(F.col("reject_reason").isNotNull())
        .select(
            *[F.col(f"raw_{name}").alias(name) for name in RAW_COLUMNS],
            F.col(CORRUPT_COLUMN).alias("raw_line"),
            "reject_reason",
            F.date_format("dt", "yyyy-MM-dd").alias("dt"),
        )
    )


# ---------------------------------------------------------------------------
# Data quality metrics and gate
# ---------------------------------------------------------------------------

def _empty_metrics():
    return {
        "rows_read": 0,
        "rows_clean": 0,
        "rows_rejected": 0,
        "reject_rate": None,
        "format_errors": 0,
        "format_error_rate": None,
        "rejected_by_reason": {},
        "clean_invoices": 0,
        "clean_customers": 0,
        "clean_revenue": 0.0,
    }


def compute_metrics(classified: DataFrame, days):
    """Per-day counts: rows read, clean, rejected by reason, clean totals.

    Returns ``{day_iso: metrics_dict}`` for every day in ``days`` (days with
    no rows get zeros). All aggregation runs in Spark; only a few rows per
    day reach the driver.
    """
    metrics = {day.isoformat(): _empty_metrics() for day in days}

    reason_counts = (
        classified.groupBy(F.date_format("dt", "yyyy-MM-dd").alias("d"),
                           "reject_reason")
        .count()
        .collect()
    )
    for row in reason_counts:
        day_metrics = metrics.setdefault(row["d"], _empty_metrics())
        day_metrics["rows_read"] += row["count"]
        if row["reject_reason"] is None:
            day_metrics["rows_clean"] += row["count"]
        else:
            day_metrics["rows_rejected"] += row["count"]
            day_metrics["rejected_by_reason"][row["reject_reason"]] = (
                row["count"])

    clean_totals = (
        classified.filter(F.col("reject_reason").isNull())
        .groupBy(F.date_format("dt", "yyyy-MM-dd").alias("d"))
        .agg(F.countDistinct("InvoiceNo").alias("invoices"),
             F.countDistinct("CustomerID").alias("customers"),
             F.sum("LineTotal").alias("revenue"))
        .collect()
    )
    for row in clean_totals:
        day_metrics = metrics[row["d"]]
        day_metrics["clean_invoices"] = row["invoices"]
        day_metrics["clean_customers"] = row["customers"]
        day_metrics["clean_revenue"] = round(float(row["revenue"] or 0), 2)

    for day_metrics in metrics.values():
        by_reason = day_metrics["rejected_by_reason"]
        day_metrics["format_errors"] = sum(
            n for reason, n in by_reason.items()
            if reason in FORMAT_ERROR_REASONS)
        if day_metrics["rows_read"]:
            day_metrics["reject_rate"] = round(
                day_metrics["rows_rejected"] / day_metrics["rows_read"], 4)
            day_metrics["format_error_rate"] = round(
                day_metrics["format_errors"] / day_metrics["rows_read"], 4)
        day_metrics["rejected_by_reason"] = dict(sorted(by_reason.items()))
    return metrics


def gate_failures(metrics, max_format_error_rate=DEFAULT_MAX_FORMAT_ERROR_RATE,
                  max_reject_rate=DEFAULT_MAX_REJECT_RATE):
    """Return ``{day: problem}`` for days that fail the quality gate.

    A day fails if it has no rows, no clean row, too many format errors
    (the file looks broken) or too many rejects overall.
    """
    failures = {}
    for day, day_metrics in sorted(metrics.items()):
        if day_metrics["rows_read"] == 0:
            failures[day] = "no rows in raw file"
        elif day_metrics["rows_clean"] == 0:
            failures[day] = "no clean rows"
        elif day_metrics["format_error_rate"] > max_format_error_rate:
            failures[day] = (
                f"format error rate {day_metrics['format_error_rate']:.2%} "
                f"is above the limit {max_format_error_rate:.2%}")
        elif day_metrics["reject_rate"] > max_reject_rate:
            failures[day] = (
                f"reject rate {day_metrics['reject_rate']:.1%} is above "
                f"the limit {max_reject_rate:.0%}")
    return failures


def write_metrics(metrics_dir, metrics, status_by_day, run_info):
    """Write one ``dt=YYYY-MM-DD/clean.json`` per day (driver, local disk)."""
    for day, day_metrics in metrics.items():
        folder = os.path.join(metrics_dir, f"dt={day}")
        os.makedirs(folder, exist_ok=True)
        payload = {"job": "pyspark_clean", "date": day,
                   "status": status_by_day[day], **day_metrics, **run_info}
        tmp_path = os.path.join(folder, "clean.json.tmp")
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
        os.replace(tmp_path, os.path.join(folder, "clean.json"))


# ---------------------------------------------------------------------------
# Write
# ---------------------------------------------------------------------------

def curated_partition(curated_dir, day):
    """Folder of one day in curated, e.g. ``year=2011/month=12/day=09``."""
    return os.path.join(curated_dir, f"year={day:%Y}", f"month={day:%m}",
                        f"day={day:%d}")


def write_outputs(spark, classified, paths, days, metrics):
    """Write curated and rejected rows, replacing only the given days.

    Dynamic overwrite replaces the partitions that appear in the data. A
    day that now has no rows would keep its old partition, so those are
    deleted explicitly: a rerun always leaves exactly this run's result.
    """
    (curated_rows(classified)
     .repartition(*PARTITION_COLUMNS)  # one file per day, no small files
     .write.mode("overwrite")
     .partitionBy(*PARTITION_COLUMNS)
     .parquet(paths["curated"]))

    (rejected_rows(classified)
     .repartition("dt")
     .write.mode("overwrite")
     .partitionBy("dt")
     .parquet(paths["rejected"]))

    for day in days:
        day_metrics = metrics[day.isoformat()]
        if day_metrics["rows_clean"] == 0:
            delete_path(spark, curated_partition(paths["curated"], day))
        if day_metrics["rows_rejected"] == 0:
            delete_path(spark, os.path.join(paths["rejected"],
                                            f"dt={day.isoformat()}"))


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _parse_date_arg(value):
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"'{value}' is not a date in YYYY-MM-DD format") from None


def _parse_rate_arg(value):
    rate = float(value)
    if not 0 <= rate <= 1:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return rate


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Clean raw daily transactions into curated Parquet.")
    when = parser.add_mutually_exclusive_group(required=True)
    when.add_argument("--date", type=_parse_date_arg,
                      help="the one day to process (Airflow: {{ ds }})")
    when.add_argument("--start-date", type=_parse_date_arg,
                      help="first day of a range (initial load); "
                           "needs --end-date")
    parser.add_argument("--end-date", type=_parse_date_arg,
                        help="last day of the range, inclusive")
    parser.add_argument("--data-root", default="data",
                        help="folder holding raw/, curated/ and audit/ "
                             "(default: data; /data in Docker)")
    parser.add_argument("--max-format-error-rate", type=_parse_rate_arg,
                        default=DEFAULT_MAX_FORMAT_ERROR_RATE,
                        help="fail if more than this share of a day's rows "
                             "are malformed or unparseable (default: "
                             f"{DEFAULT_MAX_FORMAT_ERROR_RATE})")
    parser.add_argument("--max-reject-rate", type=_parse_rate_arg,
                        default=DEFAULT_MAX_REJECT_RATE,
                        help="fail if a day rejects more than this share of "
                             "rows for any reason (default: "
                             f"{DEFAULT_MAX_REJECT_RATE})")
    parser.add_argument("--keep-non-product", action="store_true",
                        help="keep postage, fees and other non-product "
                             "stock codes in curated")
    return parser


def resolve_days(args, parser):
    """Turn the arguments into the list of days to process."""
    if args.date:
        if args.end_date:
            parser.error("--end-date only goes with --start-date")
        return [args.date]
    if not args.end_date:
        parser.error("--start-date needs --end-date")
    if args.start_date > args.end_date:
        parser.error("--start-date must not be after --end-date")
    return days_between(args.start_date, args.end_date)


def run(spark, days, data_root,
        max_format_error_rate=DEFAULT_MAX_FORMAT_ERROR_RATE,
        max_reject_rate=DEFAULT_MAX_REJECT_RATE,
        keep_non_product=False, single_day=True):
    """Clean ``days`` and return ``(exit_code, summary_dict)``.

    With ``single_day`` a missing raw file is an error; for a range, days
    without a file (Saturdays, holidays) are skipped.
    """
    start_time = datetime.now()
    paths = data_paths(data_root)
    summary = {"job": "pyspark_clean", "first_day": days[0].isoformat(),
               "last_day": days[-1].isoformat()}

    present = [d for d in days
               if path_exists(spark, raw_file(paths["raw"], d))]
    missing = sorted(set(days) - set(present))
    if single_day and missing:
        log.error("Raw file not found: %s", raw_file(paths["raw"], days[0]))
        return EXIT_BAD_INPUT, {**summary, "status": "MISSING_INPUT"}
    if not present:
        log.error("No raw files between %s and %s under %s",
                  days[0], days[-1], paths["raw"])
        return EXIT_BAD_INPUT, {**summary, "status": "MISSING_INPUT"}
    if missing:
        log.info("Skipping %d days with no raw file", len(missing))

    raw = read_raw(spark, paths["raw"],
                   [raw_file(paths["raw"], d) for d in present])
    classified = clean_transactions(raw, keep_non_product).cache()
    try:
        metrics = compute_metrics(classified, present)
        failures = gate_failures(metrics, max_format_error_rate,
                                 max_reject_rate)
        for day, problem in failures.items():
            log.error("Data quality gate failed for %s: %s", day, problem)

        # All or nothing: if one day fails, no day of this run is written.
        status = "FAILED_DQ_GATE" if failures else "SUCCESS"
        if not failures:
            write_outputs(spark, classified, paths, present, metrics)
        run_info = {"max_format_error_rate": max_format_error_rate,
                    "max_reject_rate": max_reject_rate,
                    "keep_non_product": keep_non_product,
                    "written_at": datetime.now().isoformat(
                        timespec="seconds")}
        write_metrics(
            paths["metrics"], metrics,
            {d: ("FAILED_DQ_GATE" if d in failures else status)
             for d in metrics},
            run_info)
    finally:
        classified.unpersist()

    totals = {key: sum(m[key] for m in metrics.values())
              for key in ("rows_read", "rows_clean", "rows_rejected",
                          "format_errors")}
    elapsed_seconds = round((datetime.now() - start_time).total_seconds(), 2)
    summary.update(status=status, days=len(present), duration_seconds=elapsed_seconds, **totals)
    for day, day_metrics in sorted(metrics.items()):
        log.info(
            "pyspark_clean | date=%s | input_rows=%d | clean_rows=%d | rejected_rows=%d | format_errors=%d | output_path=%s",
            day, day_metrics["rows_read"], day_metrics["rows_clean"],
            day_metrics["rows_rejected"], day_metrics["format_errors"],
            paths["curated"],
        )
        log.info("pyspark_clean | date=%s | rejects_by_reason=%s", day, json.dumps(day_metrics["rejected_by_reason"]))
    log.info("pyspark_clean | status=%s | total_days=%d | duration=%.2fs", status, len(present), elapsed_seconds)
    return (EXIT_DQ_GATE if failures else EXIT_OK), summary


def main(argv=None):
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    days = resolve_days(args, parser)

    spark = build_spark()
    try:
        exit_code, summary = run(
            spark, days, args.data_root,
            max_format_error_rate=args.max_format_error_rate,
            max_reject_rate=args.max_reject_rate,
            keep_non_product=args.keep_non_product,
            single_day=args.date is not None)
        if exit_code != EXIT_OK:
            raise RuntimeError(f"pyspark_clean finished with error code {exit_code}: {summary}")
    except Exception as exc:
        log.exception("pyspark_clean encountered fatal error: %s", exc)
        raise
    finally:
        spark.stop()

    log.info("Done: %s", summary)
    print(json.dumps(summary))  # last stdout line -> XCom (BashOperator)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

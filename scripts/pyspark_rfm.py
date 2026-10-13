"""Compute daily RFM scores per customer from curated Parquet.

This is the ``compute_rfm_metrics`` task of the Airflow DAG. The DAG runs it
once per logical date (``{{ ds }}``)::

    spark-submit scripts/pyspark_rfm.py --date 2011-12-09 --data-root /data

For a backfill, pass a date range instead (days without a curated partition,
e.g. Saturdays, are skipped)::

    spark-submit scripts/pyspark_rfm.py \
        --start-date 2011-12-01 --end-date 2011-12-09 --data-root /data

Run from the repository root; ``--data-root`` defaults to ``data``. Load the
curated history with ``pyspark_clean.py`` before running.

Input:

    <root>/curated/year=YYYY/month=MM/day=DD/       clean rows (Parquet)

Output:

    <root>/analytics/rfm_daily/dt=YYYY-MM-DD/       one row per customer
    <root>/audit/dq_metrics/dt=YYYY-MM-DD/rfm.json  daily metrics

Definitions, for a snapshot day D and every customer with an invoice on or
before D (data after D never influences the snapshot):

* Recency   = days between D and the customer's last invoice day.
* Frequency = number of distinct invoices.
* Monetary  = sum of LineTotal in GBP (exact decimal).

Scores run from 1 (worst) to 5 (best). A score is ``ceil(5 * cume_dist)`` of
the metric, so customers with the same value always get the same score
(``ntile`` would split ties at random). Recency is ranked in reverse: the
most recent customers score 5. The segment is a rule on the R and F scores.
A customer is inactive if Recency is above ``--inactive-days``.

Design rules:

* Idempotent: a rerun overwrites only the ``dt=`` folder of the day it
  processes, including an empty one. Other days stay untouched.
* The curated schema and values are checked before writing anything. Null or
  non-positive amounts and quantities are errors, not silently dropped.
* The last line on stdout is a one-line JSON summary (a BashOperator pushes
  it to XCom).

Exit codes: 0 success, 1 missing or incompatible input, 2 invalid curated data.
Argument parsing also uses exit code 2 for invalid command-line arguments.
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

log = logging.getLogger("pyspark_rfm")

# The columns consumed from pyspark_clean.py; extra curated columns are fine.
INPUT_TYPES = {
    "InvoiceNo": T.StringType(),
    "CustomerID": T.StringType(),
    "InvoiceDay": T.DateType(),
    "Quantity": T.IntegerType(),
    "LineTotal": T.DecimalType(18, 3),
}

# Spark widens SUM(decimal(18,3)) to decimal(28,3).
MONETARY_TYPE = T.DecimalType(28, 3)
CURRENCY = "GBP"
SCORE_LEVELS = 5
DEFAULT_INACTIVE_DAYS = 90

# Segment names, checked in this order (first rule that matches wins).
CHAMPIONS = "Champions"
LOYAL = "Loyal"
NEW_OR_PROMISING = "New or Promising"
AT_RISK = "At Risk"
LOST = "Lost"
NEEDS_ATTENTION = "Needs Attention"
SEGMENTS = (CHAMPIONS, LOYAL, NEW_OR_PROMISING, AT_RISK, LOST,
            NEEDS_ATTENTION)

RFM_COLUMNS = [
    "CustomerID", "snapshot_date", "last_invoice_day", "Recency",
    "Frequency", "Monetary", "r_score", "f_score", "m_score", "rfm_score",
    "segment", "is_high_value", "is_inactive", "currency",
]

EXIT_OK = 0
EXIT_BAD_INPUT = 1
EXIT_INVALID_DATA = 2


# ---------------------------------------------------------------------------
# Spark session and paths
# ---------------------------------------------------------------------------

def build_spark(app_name="pyspark_rfm"):
    """Create the SparkSession; the master URL comes from spark-submit."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.ansi.enabled", "false")
        # Match the session used to write curated InvoiceDate/InvoiceDay.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Small daily batch data; use 4 shuffle partitions instead of default 200
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def data_paths(data_root):
    """Return the input and output locations under ``data_root``."""
    return {
        "curated": os.path.join(data_root, "curated"),
        "rfm": os.path.join(data_root, "analytics", "rfm_daily"),
        "metrics": os.path.join(data_root, "audit", "dq_metrics"),
    }


def curated_partition(curated_dir, day):
    """Folder of one day, matching pyspark_clean.py's partition layout."""
    return os.path.join(curated_dir, f"year={day:%Y}", f"month={day:%m}",
                        f"day={day:%d}")


def path_exists(spark, path):
    """True if ``path`` exists according to Spark's Hadoop filesystem."""
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.exists(jvm_path)


def days_between(start, end):
    """Every calendar day from ``start`` to ``end``, both included."""
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


# ---------------------------------------------------------------------------
# Read
# ---------------------------------------------------------------------------

def read_curated(spark, curated_dir, last_day):
    """Read the typed Parquet history through ``last_day``, inclusive.

    Validate the stored types rather than casting bad input into silent nulls.
    """
    df = spark.read.option("basePath", curated_dir).parquet(curated_dir)
    stored_types = {field.name: field.dataType for field in df.schema.fields}
    problems = []
    for name, expected in INPUT_TYPES.items():
        actual = stored_types.get(name)
        if actual != expected:
            problems.append(f"{name}: expected {expected}, found {actual}")
    if problems:
        raise ValueError("Incompatible curated schema: " + "; ".join(problems))

    return (df.select(*INPUT_TYPES)
            .filter((F.col("InvoiceDay") <= F.lit(last_day))
                    | F.col("InvoiceDay").isNull()))


# ---------------------------------------------------------------------------
# Transform (pure DataFrame functions, unit tested)
# ---------------------------------------------------------------------------

def invalid_rows(transactions: DataFrame) -> DataFrame:
    """Rows that break the curated contract (should never exist)."""
    def blank(name):
        return F.col(name).isNull() | (F.trim(F.col(name)) == "")

    return transactions.filter(
        blank("InvoiceNo") | blank("CustomerID")
        | F.col("InvoiceDay").isNull()
        | F.col("Quantity").isNull() | (F.col("Quantity") <= 0)
        | F.col("LineTotal").isNull() | (F.col("LineTotal") <= 0))


def _score(metric, descending=False):
    """Score 1..SCORE_LEVELS from the cumulative share of customers.

    Ties share a score. ``descending`` ranks small values as best (Recency).
    """
    order = F.col(metric).desc() if descending else F.col(metric).asc()
    # One global window: it holds one row per customer (thousands), not
    # transactions, so a single partition is acceptable here.
    cume = F.cume_dist().over(Window.orderBy(order))
    return F.least(F.lit(SCORE_LEVELS),
                   F.ceil(cume * SCORE_LEVELS)).cast("int")


def segment_of(r_score, f_score):
    """Business segment from the R and F scores."""
    return (
        F.when((r_score >= 4) & (f_score >= 4), CHAMPIONS)
        .when((r_score >= 3) & (f_score >= 4), LOYAL)
        .when((r_score >= 4) & (f_score <= 2), NEW_OR_PROMISING)
        .when((r_score <= 2) & (f_score >= 3), AT_RISK)
        .when((r_score <= 2) & (f_score <= 2), LOST)
        .otherwise(NEEDS_ATTENTION)
    )


def compute_rfm(transactions: DataFrame, day,
                inactive_days=DEFAULT_INACTIVE_DAYS) -> DataFrame:
    """RFM table of every customer with an invoice on or before ``day``."""
    snapshot = F.lit(day).cast("date")
    rfm = (
        transactions.filter(F.col("InvoiceDay") <= snapshot)
        .groupBy("CustomerID")
        .agg(F.max("InvoiceDay").alias("last_invoice_day"),
             F.countDistinct("InvoiceNo").alias("Frequency"),
             F.sum("LineTotal").cast(MONETARY_TYPE).alias("Monetary"))
        .withColumn("snapshot_date", snapshot)
        .withColumn("Recency",
                    F.datediff("snapshot_date", "last_invoice_day"))
        .withColumn("Frequency", F.col("Frequency").cast("int"))
    )
    rfm = (
        rfm
        .withColumn("r_score", _score("Recency", descending=True))
        .withColumn("f_score", _score("Frequency"))
        .withColumn("m_score", _score("Monetary"))
        .withColumn("rfm_score", F.concat_ws(
            "", F.col("r_score"), F.col("f_score"), F.col("m_score")))
        .withColumn("segment",
                    segment_of(F.col("r_score"), F.col("f_score")))
        .withColumn("is_high_value",
                    (F.col("f_score") >= 4) & (F.col("m_score") >= 4))
        .withColumn("is_inactive", F.col("Recency") > F.lit(inactive_days))
        .withColumn("currency", F.lit(CURRENCY))
    )
    return rfm.select(*RFM_COLUMNS)


def compute_metrics(rfm: DataFrame, inactive_days):
    """Daily totals for the audit file (a few rows reach the driver)."""
    row = rfm.agg(
        F.count("*").alias("customers"),
        F.sum("Frequency").alias("invoices"),
        F.sum("Monetary").alias("revenue"),
        F.sum(F.col("is_high_value").cast("int")).alias("high_value"),
        F.sum(F.col("is_inactive").cast("int")).alias("inactive"),
        F.avg("Recency").alias("avg_recency"),
    ).collect()[0]
    by_segment = {r["segment"]: r["n"] for r in
                  rfm.groupBy("segment").agg(F.count("*").alias("n"))
                  .collect()}
    return {
        "customers": row["customers"],
        "invoices": int(row["invoices"] or 0),
        "revenue": round(float(row["revenue"] or 0), 2),
        "high_value_customers": int(row["high_value"] or 0),
        "inactive_customers": int(row["inactive"] or 0),
        "inactive_days": inactive_days,
        "avg_recency_days": round(float(row["avg_recency"] or 0), 2),
        "customers_by_segment": {s: by_segment[s] for s in SEGMENTS
                                 if s in by_segment},
    }


# ---------------------------------------------------------------------------
# Write
# ---------------------------------------------------------------------------

def write_outputs(rfm: DataFrame, rfm_dir, day):
    """Replace one day's RFM table.

    Write directly to dt=... so a rerun fully replaces that day and leaves
    the other days alone.
    """
    target = os.path.join(rfm_dir, f"dt={day.isoformat()}")
    (rfm.coalesce(1)  # one small file per day
     .write.mode("overwrite").parquet(target))


def write_metrics(metrics_dir, day, metrics):
    """Write dt=.../rfm.json atomically (driver, local/shared disk)."""
    folder = os.path.join(metrics_dir, f"dt={day.isoformat()}")
    os.makedirs(folder, exist_ok=True)
    payload = {"job": "pyspark_rfm", "date": day.isoformat(),
               "status": "SUCCESS", **metrics,
               "written_at": datetime.now().isoformat(timespec="seconds")}
    tmp_path = os.path.join(folder, "rfm.json.tmp")
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, allow_nan=False)
    os.replace(tmp_path, os.path.join(folder, "rfm.json"))


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _parse_date_arg(value):
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"'{value}' is not a date in YYYY-MM-DD format") from None


def _parse_days_arg(value):
    days = int(value)
    if days < 0:
        raise argparse.ArgumentTypeError("must be zero or more")
    return days


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Compute daily RFM scores from curated Parquet.")
    when = parser.add_mutually_exclusive_group(required=True)
    when.add_argument("--date", type=_parse_date_arg,
                      help="the one day to process (Airflow: {{ ds }})")
    when.add_argument("--start-date", type=_parse_date_arg,
                      help="first day of a backfill; needs --end-date")
    parser.add_argument("--end-date", type=_parse_date_arg,
                        help="last day of the backfill, inclusive")
    parser.add_argument("--data-root", default="data",
                        help="folder holding curated/, analytics/ and audit/ "
                             "(default: data; /data in Docker)")
    parser.add_argument("--inactive-days", type=_parse_days_arg,
                        default=DEFAULT_INACTIVE_DAYS,
                        help="a customer is inactive after this many days "
                             f"without an order (default: "
                             f"{DEFAULT_INACTIVE_DAYS})")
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


def run(spark, days, data_root, inactive_days=DEFAULT_INACTIVE_DAYS,
        single_day=True):
    """Compute RFM for ``days`` and return ``(exit_code, summary_dict)``.

    A missing partition fails a single-day run. A backfill skips absent
    partitions. Each snapshot uses all curated history up to its day.
    """
    start_time = datetime.now()
    paths = data_paths(data_root)
    summary = {"job": "pyspark_rfm", "first_day": days[0].isoformat(),
               "last_day": days[-1].isoformat()}
    present = [d for d in days
               if path_exists(spark, curated_partition(paths["curated"], d))]
    missing = sorted(set(days) - set(present))
    if (single_day and missing) or not present:
        log.error("Curated input not found for %s to %s under %s",
                  days[0], days[-1], paths["curated"])
        return EXIT_BAD_INPUT, {**summary, "status": "MISSING_INPUT"}
    if missing:
        log.info("Skipping %d days with no curated partition", len(missing))

    try:
        transactions = read_curated(spark, paths["curated"], days[-1])
    except ValueError as exc:
        log.error("%s", exc)
        return EXIT_BAD_INPUT, {**summary, "status": "INVALID_SCHEMA"}
    transactions = transactions.cache()
    try:
        if invalid_rows(transactions).limit(1).count():
            log.error("Curated contains null, blank or non-positive "
                      "required values")
            return EXIT_INVALID_DATA, {**summary, "status": "INVALID_CURATED"}

        daily = {}
        for day in present:
            rfm = compute_rfm(transactions, day, inactive_days).cache()
            try:
                metrics = compute_metrics(rfm, inactive_days)
                write_outputs(rfm, paths["rfm"], day)
                write_metrics(paths["metrics"], day, metrics)
                daily[day.isoformat()] = metrics
                log.info(
                    "pyspark_rfm | date=%s | total_customers=%d | high_value=%d | inactive=%d | output_path=%s",
                    day, metrics["customers"], metrics["high_value_customers"],
                    metrics["inactive_customers"], paths["rfm"],
                )
                log.info("pyspark_rfm | date=%s | segments=%s", day, json.dumps(metrics["customers_by_segment"]))
            finally:
                rfm.unpersist()
    finally:
        transactions.unpersist()

    elapsed_seconds = round((datetime.now() - start_time).total_seconds(), 2)
    last = daily[present[-1].isoformat()]
    summary.update(status="SUCCESS", days=len(present),
                   skipped_days=len(missing), customers=last["customers"],
                   high_value_customers=last["high_value_customers"],
                   inactive_customers=last["inactive_customers"],
                   duration_seconds=elapsed_seconds)
    log.info("pyspark_rfm | status=SUCCESS | total_days=%d | duration=%.2fs", len(present), elapsed_seconds)
    return EXIT_OK, summary


def main(argv=None):
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    # Avoid an INFO shutdown message from Py4J following the job summary.
    logging.getLogger("py4j").setLevel(logging.WARN)
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    days = resolve_days(args, parser)

    spark = build_spark()
    try:
        exit_code, summary = run(
            spark, days, args.data_root,
            inactive_days=args.inactive_days,
            single_day=args.date is not None)
        if exit_code != EXIT_OK:
            raise RuntimeError(f"pyspark_rfm finished with error code {exit_code}: {summary}")
    except Exception as exc:
        log.exception("pyspark_rfm encountered fatal error: %s", exc)
        raise
    finally:
        spark.stop()

    log.info("Done: %s", summary)
    print(json.dumps(summary, allow_nan=False))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

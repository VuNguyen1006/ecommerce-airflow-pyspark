"""Flag unusually large UCI Online Retail orders from curated Parquet.

This is the ``detect_anomalies`` task of the Airflow DAG. The DAG runs it
once per logical date (``{{ ds }}``)::

    spark-submit scripts/pyspark_anomalies.py \
        --date 2011-12-09 --data-root /data

For a backfill, pass a date range instead (days without curated partitions
are skipped)::

    spark-submit scripts/pyspark_anomalies.py \
        --start-date 2011-12-01 --end-date 2011-12-09 --data-root /data

Run from the repository root; ``--data-root`` defaults to ``data``. It is a
local folder or shared volume visible to the Spark driver and executors.
Load the curated history with ``pyspark_clean.py`` before running a backfill.

Input:

    <root>/curated/year=YYYY/month=MM/day=DD/       clean rows (Parquet)

Output:

    <root>/audit/anomalies/dt=YYYY-MM-DD/           flagged orders (Parquet)
    <root>/audit/dq_metrics/dt=YYYY-MM-DD/anomalies.json   daily metrics

Design rules:

* Unit = invoice, not transaction line. OrderTotal is the exact decimal sum
  of LineTotal. Each invoice must have one customer and one calendar day.
* For each processing day, mean and sample standard deviation are computed
  from invoices strictly BEFORE that day. Today's orders and future data
  never influence their own threshold.
* Flag an order above mean + 3 * sigma OR above 5,000 GBP. The multipliers
  are configurable and the audit records which rule fired.
* With fewer than two historical invoices or zero standard deviation, only
  the fixed amount rule is active; metrics record that fallback explicitly.
* Idempotent: overwrite only the day's output directory, including an empty
  Parquet dataset when no order is flagged. Other days stay untouched.
* Curated schema and order consistency are checked before writing anything.
  Null or non-positive amounts and quantities are errors, not silently dropped.
* Finding anomalies is a successful run. The job prints a JSON summary, and
  Airflow can read the metrics file; shutdown logs can follow stdout JSON.

Cleaning removes cancellation lines but keeps their original sale invoices.
These flags support an audit; they are not proof of fraud or net revenue.

Exit codes: 0 success, 1 missing or incompatible input, 2 invalid curated data.
Argument parsing also uses exit code 2 for invalid command-line arguments.
"""

import argparse
import json
import logging
import math
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger("pyspark_anomalies")

# The columns consumed from pyspark_clean.py; extra curated columns are fine.
INPUT_TYPES = {
    "InvoiceNo": T.StringType(),
    "CustomerID": T.StringType(),
    "Country": T.StringType(),
    "InvoiceDay": T.DateType(),
    "Quantity": T.IntegerType(),
    "LineTotal": T.DecimalType(18, 3),
}

# Spark widens SUM(decimal(18,3)) to decimal(28,3). Keep that precision for
# order amounts; only the statistical calculations use double precision.
ORDER_TOTAL_TYPE = T.DecimalType(28, 3)
DEFAULT_SIGMA_MULTIPLIER = 3.0
DEFAULT_AMOUNT_THRESHOLD = Decimal("5000.000")
CURRENCY = "GBP"

READY = "READY"
INSUFFICIENT_HISTORY = "INSUFFICIENT_HISTORY"
ZERO_VARIANCE = "ZERO_VARIANCE"

ANOMALY_COLUMNS = [
    "InvoiceNo", "CustomerID", "Country", "InvoiceDay",
    "LineCount", "TotalQuantity", "OrderTotal",
    "history_invoices", "history_first_day", "history_last_day",
    "history_mean", "history_stddev", "threshold_status",
    "sigma_multiplier", "statistical_threshold", "fixed_threshold",
    "above_statistical_threshold", "above_fixed_threshold",
    "anomaly_reason", "currency",
]

EXIT_OK = 0
EXIT_BAD_INPUT = 1
EXIT_DQ_GATE = 2


# ---------------------------------------------------------------------------
# Spark session and paths
# ---------------------------------------------------------------------------

def build_spark(app_name="pyspark_anomalies"):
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
    """Return the input and audit locations under ``data_root``."""
    return {
        "curated": os.path.join(data_root, "curated"),
        "anomalies": os.path.join(data_root, "audit", "anomalies"),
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
    Country can be null; the other consumed columns must have usable values.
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

def aggregate_orders(transactions: DataFrame) -> DataFrame:
    """Sum clean lines into invoices; keep counts for consistency checks."""
    return (
        transactions.groupBy("InvoiceNo")
        .agg(
            F.min("CustomerID").alias("CustomerID"),
            F.min("Country").alias("Country"),
            F.min("InvoiceDay").alias("InvoiceDay"),
            F.count("*").alias("LineCount"),
            F.sum("Quantity").alias("TotalQuantity"),
            F.sum("LineTotal").cast(ORDER_TOTAL_TYPE).alias("OrderTotal"),
            F.countDistinct("InvoiceDay").alias("_day_count"),
            F.countDistinct("CustomerID").alias("_customer_count"),
        )
    )


def compute_thresholds(orders: DataFrame, day,
                       sigma_multiplier=DEFAULT_SIGMA_MULTIPLIER) -> DataFrame:
    """One row of statistics from invoices strictly before ``day``.

    stddev_samp matches the notebook's pandas Series.std() (ddof=1).
    The statistical threshold is null when only the fixed rule can be used.
    """
    return (
        orders.filter(F.col("InvoiceDay") < F.lit(day))
        .agg(
            F.count("*").alias("history_invoices"),
            F.min("InvoiceDay").alias("history_first_day"),
            F.max("InvoiceDay").alias("history_last_day"),
            F.avg(F.col("OrderTotal").cast("double")).alias("history_mean"),
            F.stddev_samp(F.col("OrderTotal").cast("double"))
            .alias("history_stddev"),
        )
        .withColumn(
            "threshold_status",
            F.when(F.col("history_invoices") < 2, INSUFFICIENT_HISTORY)
            .when(F.col("history_stddev") <= 0, ZERO_VARIANCE)
            .otherwise(READY))
        .withColumn("sigma_multiplier", F.lit(float(sigma_multiplier)))
        .withColumn(
            "statistical_threshold",
            F.when(F.col("threshold_status") == READY,
                   F.col("history_mean")
                   + F.col("sigma_multiplier") * F.col("history_stddev")))
    )


def flag_anomalies(orders: DataFrame, thresholds: DataFrame, day,
                   amount_threshold=DEFAULT_AMOUNT_THRESHOLD) -> DataFrame:
    """Evaluate today's invoices against either upper threshold.

    Keep unflagged invoices for metrics. A null statistical threshold always
    means False for that rule, so it never masks a fixed-threshold match.
    """
    return (
        orders.filter(F.col("InvoiceDay") == F.lit(day))
        .crossJoin(F.broadcast(thresholds))
        .withColumn("fixed_threshold",
                    F.lit(amount_threshold).cast(ORDER_TOTAL_TYPE))
        .withColumn(
            "above_statistical_threshold",
            F.coalesce(F.col("OrderTotal") > F.col("statistical_threshold"),
                       F.lit(False)))
        .withColumn("above_fixed_threshold",
                    F.col("OrderTotal") > F.col("fixed_threshold"))
        .withColumn("is_anomaly", F.col("above_statistical_threshold")
                    | F.col("above_fixed_threshold"))
        .withColumn(
            "anomaly_reason",
            F.concat_ws(
                ",",
                F.when(F.col("above_statistical_threshold"),
                       "above_mean_sigma"),
                F.when(F.col("above_fixed_threshold"), "above_fixed_amount")))
        .withColumn("currency", F.lit(CURRENCY))
    )


# ---------------------------------------------------------------------------
# Data quality checks and metrics
# ---------------------------------------------------------------------------

def invalid_rows(transactions: DataFrame) -> DataFrame:
    """Rows violating the curated contract; nothing is silently excluded."""
    return transactions.filter(
        F.col("InvoiceNo").isNull() | (F.trim("InvoiceNo") == "")
        | F.col("CustomerID").isNull() | (F.trim("CustomerID") == "")
        | F.col("InvoiceDay").isNull()
        | F.col("Quantity").isNull() | (F.col("Quantity") <= 0)
        | F.col("LineTotal").isNull() | (F.col("LineTotal") <= 0)
    )


def invalid_orders(orders: DataFrame) -> DataFrame:
    """Invoices spanning customers/days, or overflowing decimal totals."""
    return orders.filter(
        (F.col("_day_count") != 1) | (F.col("_customer_count") != 1)
        | F.col("OrderTotal").isNull() | (F.col("OrderTotal") <= 0)
    )


def compute_metrics(evaluated: DataFrame, thresholds: DataFrame,
                    amount_threshold=DEFAULT_AMOUNT_THRESHOLD):
    """Collect only one row of counts and one row of threshold statistics."""
    counts = evaluated.agg(
        F.count("*").alias("invoices_evaluated"),
        F.sum(F.col("is_anomaly").cast("long")).alias("anomalies"),
        F.sum(F.col("above_statistical_threshold").cast("long"))
        .alias("above_statistical_count"),
        F.sum(F.col("above_fixed_threshold").cast("long"))
        .alias("above_fixed_count"),
    ).first().asDict()
    counts = {key: value or 0 for key, value in counts.items()}
    stats = thresholds.first().asDict()
    for name in ("history_first_day", "history_last_day"):
        stats[name] = stats[name].isoformat() if stats[name] else None
    return {
        **counts, **stats,
        "fixed_threshold": str(amount_threshold),
        "currency": CURRENCY,
        "anomaly_rate": round(counts["anomalies"]
                              / counts["invoices_evaluated"], 4)
        if counts["invoices_evaluated"] else 0.0,
    }


# ---------------------------------------------------------------------------
# Write
# ---------------------------------------------------------------------------

def write_outputs(evaluated: DataFrame, anomalies_dir, day):
    """Replace one day's audit, including a typed empty Parquet result.

    Write directly to dt=... instead of dynamic partition overwrite: an
    empty DataFrame must replace stale anomalies from a previous run too.
    """
    target = os.path.join(anomalies_dir, f"dt={day.isoformat()}")
    (evaluated.filter(F.col("is_anomaly"))
     .select(*ANOMALY_COLUMNS)
     .coalesce(1)  # daily flags are small; avoid many tiny audit files
     .write.mode("overwrite").parquet(target))


def write_metrics(metrics_dir, day, metrics):
    """Write dt=.../anomalies.json atomically (driver, local/shared disk)."""
    folder = os.path.join(metrics_dir, f"dt={day.isoformat()}")
    os.makedirs(folder, exist_ok=True)
    payload = {"job": "pyspark_anomalies", "date": day.isoformat(),
               "status": "SUCCESS", **metrics,
               "written_at": datetime.now().isoformat(timespec="seconds")}
    tmp_path = os.path.join(folder, "anomalies.json.tmp")
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, allow_nan=False)
    os.replace(tmp_path, os.path.join(folder, "anomalies.json"))


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _parse_date_arg(value):
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"'{value}' is not a date in YYYY-MM-DD format") from None


def _parse_sigma_arg(value):
    multiplier = float(value)
    if not math.isfinite(multiplier) or multiplier <= 0:
        raise argparse.ArgumentTypeError(
            "must be finite and greater than zero")
    return multiplier


def _parse_amount_arg(value):
    try:
        amount = Decimal(value)
        if not amount.is_finite() or not 0 < amount < Decimal("1e25"):
            raise ValueError
        rounded = amount.quantize(Decimal("0.001"))
        if rounded != amount:
            raise ValueError
        return rounded
    except (InvalidOperation, ValueError):
        raise argparse.ArgumentTypeError(
            "must be positive, fit decimal(28,3), and have at most 3 decimals"
        ) from None


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Flag unusually large orders from curated Parquet.")
    when = parser.add_mutually_exclusive_group(required=True)
    when.add_argument("--date", type=_parse_date_arg,
                      help="the one day to process (Airflow: {{ ds }})")
    when.add_argument("--start-date", type=_parse_date_arg,
                      help="first day of a backfill; needs --end-date")
    parser.add_argument("--end-date", type=_parse_date_arg,
                        help="last day of the backfill, inclusive")
    parser.add_argument("--data-root", default="data",
                        help="folder holding curated/ and audit/ "
                             "(default: data; /data in Docker)")
    parser.add_argument("--sigma-multiplier", type=_parse_sigma_arg,
                        default=DEFAULT_SIGMA_MULTIPLIER,
                        help="standard deviations above the mean (default: 3)")
    parser.add_argument("--amount-threshold", type=_parse_amount_arg,
                        default=DEFAULT_AMOUNT_THRESHOLD,
                        help="fixed upper order amount in GBP (default: 5000)")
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
        sigma_multiplier=DEFAULT_SIGMA_MULTIPLIER,
        amount_threshold=DEFAULT_AMOUNT_THRESHOLD, single_day=True):
    """Evaluate ``days`` and return ``(exit_code, summary_dict)``.

    A missing partition fails a single-day run. A backfill skips absent
    partitions, but a present empty/invalid partition is a data quality error.
    The history is all available curated invoices before each processing day.
    """
    paths = data_paths(data_root)
    start_time = datetime.now()
    summary = {"job": "pyspark_anomalies", "first_day": days[0].isoformat(),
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
    if invalid_rows(transactions).limit(1).count():
        log.error("Curated contains null, blank or non-positive required "
                  "values")
        return EXIT_DQ_GATE, {**summary, "status": "INVALID_CURATED"}

    orders = aggregate_orders(transactions).cache()
    try:
        if invalid_orders(orders).limit(1).count():
            log.error("An invoice spans customers/days or has an invalid "
                      "total")
            return EXIT_DQ_GATE, {**summary, "status": "INVALID_ORDERS"}
        available = {row["InvoiceDay"] for row in
                     orders.select("InvoiceDay").distinct().collect()}
        empty_days = [d.isoformat() for d in present if d not in available]
        if empty_days:
            log.error("Curated partitions have no invoices: %s", empty_days)
            return EXIT_DQ_GATE, {**summary, "status": "EMPTY_CURATED",
                                  "empty_days": empty_days}

        daily_metrics = {}
        for day in present:
            thresholds = compute_thresholds(
                orders, day, sigma_multiplier).cache()
            evaluated = flag_anomalies(
                orders, thresholds, day, amount_threshold).cache()
            try:
                metrics = compute_metrics(
                    evaluated, thresholds, amount_threshold)
                write_outputs(evaluated, paths["anomalies"], day)
                write_metrics(paths["metrics"], day, metrics)
                daily_metrics[day.isoformat()] = metrics
                log.info(
                    "pyspark_anomalies | date=%s | invoices_evaluated=%d | anomalies=%d | statistical_flags=%d | fixed_flags=%d | output_path=%s",
                    day, metrics["invoices_evaluated"], metrics["anomalies"],
                    metrics["above_statistical_count"], metrics["above_fixed_count"], paths["anomalies"],
                )
                log.info("pyspark_anomalies | date=%s | threshold_status=%s | history_invoices=%d", day, metrics["threshold_status"], metrics["history_invoices"])
            finally:
                evaluated.unpersist()
                thresholds.unpersist()
    finally:
        orders.unpersist()

    elapsed_seconds = round((datetime.now() - start_time).total_seconds(), 2)
    totals = {key: sum(m[key] for m in daily_metrics.values())
              for key in ("invoices_evaluated", "anomalies",
                          "above_statistical_count", "above_fixed_count")}
    summary.update(status="SUCCESS", days=len(present),
                   skipped_days=len(missing), duration_seconds=elapsed_seconds, **totals)
    log.info("pyspark_anomalies | status=SUCCESS | total_days=%d | duration=%.2fs", len(present), elapsed_seconds)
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
            sigma_multiplier=args.sigma_multiplier,
            amount_threshold=args.amount_threshold,
            single_day=args.date is not None)
        if exit_code != EXIT_OK:
            raise RuntimeError(f"pyspark_anomalies finished with error code {exit_code}: {summary}")
    except Exception as exc:
        log.exception("pyspark_anomalies encountered fatal error: %s", exc)
        raise
    finally:
        spark.stop()

    log.info("Done: %s", summary)
    print(json.dumps(summary, allow_nan=False))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

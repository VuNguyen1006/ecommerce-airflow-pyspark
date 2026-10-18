"""Tests for scripts/pyspark_anomalies.py. Run with: pytest tests/

Check invoice aggregation, historical thresholds and audit output, including
reruns that no longer flag anything. All fixtures use small curated datasets.
Command-line tests run the script in a separate Python process.
"""

import json
import os
import subprocess
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import pyspark_anomalies as pa  # noqa: E402

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
DAY = date(2011, 12, 9)
HISTORY_DAY = DAY - timedelta(days=2)
SCHEMA = T.StructType([
    T.StructField(name, data_type, True)
    for name, data_type in pa.INPUT_TYPES.items()
])


@pytest.fixture(scope="session")
def spark():
    session = pa.build_spark("test_pyspark_anomalies")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


def transactions(spark, items):
    """(invoice, day, amount[, customer]) tuples -> curated line DataFrame."""
    rows = [(invoice, extra[0] if extra else "17850", "United Kingdom",
             day, 1, Decimal(str(amount)))
            for invoice, day, amount, *extra in items]
    return spark.createDataFrame(rows, SCHEMA)


def evaluate(spark, items, **kwargs):
    orders = pa.aggregate_orders(transactions(spark, items))
    thresholds = pa.compute_thresholds(orders, DAY)
    return pa.flag_anomalies(orders, thresholds, DAY, **kwargs)


# ---------------------------------------------------------------------------
# Unit tests: aggregation and historical rules
# ---------------------------------------------------------------------------

def test_invoice_total_is_an_exact_sum_of_lines(spark):
    orders = pa.aggregate_orders(transactions(spark, [
        ("A", DAY, "0.100"), ("A", DAY, "0.200"), ("B", DAY, "5.000"),
    ]))
    rows = {row["InvoiceNo"]: row for row in orders.collect()}
    assert rows["A"]["OrderTotal"] == Decimal("0.300")
    assert rows["A"]["LineCount"] == 2
    assert rows["A"]["TotalQuantity"] == 2
    assert rows["B"]["OrderTotal"] == Decimal("5.000")
    assert orders.schema["OrderTotal"].dataType == pa.ORDER_TOTAL_TYPE


def test_sample_statistics_exclude_today_and_future(spark):
    orders = pa.aggregate_orders(transactions(spark, [
        ("H1", HISTORY_DAY, 100), ("H2", HISTORY_DAY, 200),
        ("H3", HISTORY_DAY, 300), ("TODAY", DAY, 100000),
        ("FUTURE", DAY + timedelta(days=1), 900000),
    ]))
    stats = pa.compute_thresholds(orders, DAY).first()
    assert stats["history_invoices"] == 3
    assert stats["history_mean"] == 200
    assert stats["history_stddev"] == 100  # sample, not population deviation
    assert stats["statistical_threshold"] == 500
    assert stats["history_last_day"] < DAY


def test_strict_boundaries_and_both_reasons(spark):
    evaluated = evaluate(spark, [
        ("H1", HISTORY_DAY, 100), ("H2", HISTORY_DAY, 200),
        ("H3", HISTORY_DAY, 300), ("BOUNDARY", DAY, 500),
        ("STAT", DAY, 501), ("FIXED_BOUNDARY", DAY, 5000),
        ("BOTH", DAY, 5001),
    ])
    rows = {row["InvoiceNo"]: row for row in evaluated.collect()}
    assert set(rows) == {"BOUNDARY", "STAT", "FIXED_BOUNDARY", "BOTH"}
    assert rows["BOUNDARY"]["is_anomaly"] is False
    assert rows["STAT"]["above_statistical_threshold"] is True
    assert rows["STAT"]["above_fixed_threshold"] is False
    assert rows["FIXED_BOUNDARY"]["above_fixed_threshold"] is False
    assert rows["BOTH"]["anomaly_reason"] == (
        "above_mean_sigma,above_fixed_amount")


def test_fixed_rule_can_fire_without_statistical_rule(spark):
    row = evaluate(spark, [
        ("H1", HISTORY_DAY, 10000), ("H2", HISTORY_DAY, 20000),
        ("FIXED", DAY, 6000),
    ]).first()
    assert row["above_statistical_threshold"] is False
    assert row["above_fixed_threshold"] is True
    assert row["anomaly_reason"] == "above_fixed_amount"


@pytest.mark.parametrize("history, status", [
    ([], pa.INSUFFICIENT_HISTORY),
    ([100], pa.INSUFFICIENT_HISTORY),
    ([100, 100], pa.ZERO_VARIANCE),
])
def test_cold_start_and_zero_variance_use_fixed_rule(spark, history, status):
    items = [(f"H{i}", HISTORY_DAY, amount)
             for i, amount in enumerate(history)]
    items += [("SMALL", DAY, 200), ("LARGE", DAY, 6000)]
    rows = {r["InvoiceNo"]: r for r in evaluate(spark, items).collect()}
    assert rows["SMALL"]["is_anomaly"] is False
    assert rows["LARGE"]["is_anomaly"] is True
    assert rows["LARGE"]["above_statistical_threshold"] is False
    assert rows["LARGE"]["statistical_threshold"] is None
    assert rows["LARGE"]["threshold_status"] == status


# ---------------------------------------------------------------------------
# End-to-end: curated input, Parquet audit and JSON metrics
# ---------------------------------------------------------------------------

def write_curated(spark, root, items, day=None):
    """Write fixtures in the same partition layout as pyspark_clean.py."""
    df = transactions(spark, items)
    days = {item[1] for item in items} if day is None else {day}
    for current in days:
        target = pa.curated_partition(str(Path(root) / "curated"), current)
        (df.filter(df.InvoiceDay == current).coalesce(1)
         .write.mode("overwrite").parquet(target))


def read_audit(spark, root):
    return spark.read.parquet(str(Path(root) / "audit" / "anomalies"))


def read_metrics(root, day=DAY):
    path = Path(root) / "audit" / "dq_metrics" / f"dt={day}" / "anomalies.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_end_to_end_and_rerun_replaces_empty_results(spark, tmp_path):
    previous = DAY - timedelta(days=1)
    write_curated(spark, tmp_path, [
        ("H1", HISTORY_DAY, 100), ("H2", HISTORY_DAY, 200),
        ("H3", HISTORY_DAY, 300), ("PREVIOUS", previous, 6000),
        ("TODAY", DAY, 9000),
    ])
    code, summary = pa.run(spark, [previous, DAY], str(tmp_path),
                           single_day=False)
    assert code == pa.EXIT_OK
    assert summary["anomalies"] == 2
    metrics = read_metrics(tmp_path)
    assert metrics["history_invoices"] == 4
    assert metrics["history_last_day"] == previous.isoformat()
    assert metrics["status"] == "SUCCESS"
    assert metrics["above_fixed_count"] == 1
    rows = read_audit(spark, tmp_path).collect()
    assert {r["InvoiceNo"] for r in rows} == {"PREVIOUS", "TODAY"}
    assert rows[0]["currency"] == "GBP"

    # Identical rerun adds no duplicates and keeps the other day's partition.
    pa.run(spark, [DAY], str(tmp_path))
    assert read_audit(spark, tmp_path).count() == 2

    # Corrected input: today's former flag must disappear completely.
    write_curated(spark, tmp_path, [("TODAY", DAY, 100)])
    code, summary = pa.run(spark, [DAY], str(tmp_path))
    assert code == pa.EXIT_OK
    assert summary["anomalies"] == 0
    assert read_metrics(tmp_path)["anomalies"] == 0
    assert [r["InvoiceNo"] for r in read_audit(spark, tmp_path).collect()] == [
        "PREVIOUS"]


def test_backfill_and_single_day_have_the_same_history(spark, tmp_path):
    previous = DAY - timedelta(days=1)
    write_curated(spark, tmp_path, [
        ("H1", HISTORY_DAY, 100), ("H2", HISTORY_DAY, 200),
        ("PREVIOUS", previous, 400), ("TODAY", DAY, 6000),
        ("FUTURE", DAY + timedelta(days=1), 900000),
    ])
    pa.run(spark, [previous, DAY], str(tmp_path), single_day=False)
    backfill = read_metrics(tmp_path)
    pa.run(spark, [DAY], str(tmp_path))
    single = read_metrics(tmp_path)
    for key in ("history_invoices", "history_mean", "history_stddev",
                "statistical_threshold", "anomalies"):
        assert single[key] == backfill[key]
    assert single["history_invoices"] == 3
    assert single["history_last_day"] == previous.isoformat()


def test_missing_input_and_range_skip(spark, tmp_path):
    write_curated(spark, tmp_path, [("TODAY", DAY, 6000)])
    missing = DAY + timedelta(days=1)
    code, summary = pa.run(spark, [missing], str(tmp_path))
    assert code == pa.EXIT_BAD_INPUT
    assert summary["status"] == "MISSING_INPUT"
    assert not (tmp_path / "audit").exists()
    code, summary = pa.run(spark, [DAY, missing], str(tmp_path),
                           single_day=False)
    assert code == pa.EXIT_OK
    assert summary["days"] == 1
    assert summary["skipped_days"] == 1
    metrics = read_metrics(tmp_path)
    assert metrics["threshold_status"] == pa.INSUFFICIENT_HISTORY


def test_present_empty_partition_fails(spark, tmp_path):
    write_curated(spark, tmp_path, [], day=DAY)
    code, summary = pa.run(spark, [DAY], str(tmp_path))
    assert code == pa.EXIT_DQ_GATE
    assert summary["status"] == "EMPTY_CURATED"
    assert not (tmp_path / "audit").exists()


@pytest.mark.parametrize("items, status", [
    ([("A", DAY, -1)], "INVALID_CURATED"),
    ([("A", DAY, 100, "")], "INVALID_CURATED"),
    ([("A", DAY, 100, "1"), ("A", DAY, 100, "2")], "INVALID_ORDERS"),
    ([("A", HISTORY_DAY, 100), ("A", DAY, 100)], "INVALID_ORDERS"),
])
def test_invalid_curated_is_not_silently_dropped(spark, tmp_path,
                                              items, status):
    write_curated(spark, tmp_path, items)
    code, summary = pa.run(spark, [DAY], str(tmp_path))
    assert code == pa.EXIT_DQ_GATE
    assert summary["status"] == status
    assert not (tmp_path / "audit").exists()


def test_incompatible_schema_is_an_input_error(spark, tmp_path):
    target = pa.curated_partition(str(tmp_path / "curated"), DAY)
    (transactions(spark, [("A", DAY, 100)]).drop("LineTotal")
     .write.mode("overwrite").parquet(target))
    code, summary = pa.run(spark, [DAY], str(tmp_path))
    assert code == pa.EXIT_BAD_INPUT
    assert summary["status"] == "INVALID_SCHEMA"
    assert not (tmp_path / "audit").exists()


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def run_command_line(data_root, day, extra_args=()):
    """Run the real script with its own local Spark gateway and a timeout."""
    env = os.environ.copy()
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable
    env["PYSPARK_SUBMIT_ARGS"] = (
        "--master local[2] --conf spark.sql.shuffle.partitions=2 "
        "--conf spark.ui.enabled=false pyspark-shell")
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    env["PYTHONIOENCODING"] = "utf-8"
    # Do not let the child reuse (and stop) the pytest session's gateway.
    env.pop("PYSPARK_GATEWAY_PORT", None)
    env.pop("PYSPARK_GATEWAY_SECRET", None)
    script = ROOT / "scripts" / "pyspark_anomalies.py"
    return subprocess.run(
        [sys.executable, str(script), "--date", day.isoformat(),
         "--data-root", str(data_root), *extra_args],
        cwd=ROOT, env=env, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=300)


def command_line_summary(stdout):
    """Find the job's JSON summary, allowing shutdown logs after that line."""
    summaries = []
    for line in stdout.splitlines():
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if (isinstance(payload, dict)
                and payload.get("job") == "pyspark_anomalies"):
            summaries.append(payload)
    assert len(summaries) == 1, (
        f"Expected one anomalies summary, found {len(summaries)}. "
        f"Stdout tail:\n{stdout[-2000:]}")
    return summaries[0]


def test_arguments_and_date_resolution():
    parser = pa.build_arg_parser()
    args = parser.parse_args(["--date", "2011-12-09"])
    assert pa.resolve_days(args, parser) == [DAY]
    assert args.amount_threshold == Decimal("5000.000")
    args = parser.parse_args(["--start-date", "2011-12-01",
                              "--end-date", "2011-12-09"])
    assert len(pa.resolve_days(args, parser)) == 9
    for values in (["--date", "2011-12-09", "--end-date", "2011-12-10"],
                   ["--start-date", "2011-12-09"],
                   ["--start-date", "2011-12-09", "--end-date", "2011-12-01"]):
        with pytest.raises(SystemExit):
            pa.resolve_days(parser.parse_args(values), parser)


@pytest.mark.parametrize("option, value", [
    ("--sigma-multiplier", "nan"), ("--sigma-multiplier", "inf"),
    ("--sigma-multiplier", "0"), ("--sigma-multiplier", "-1"),
    ("--amount-threshold", "NaN"), ("--amount-threshold", "Infinity"),
    ("--amount-threshold", "0"), ("--amount-threshold", "5000.0001"),
    ("--amount-threshold", "1e25"),
])
def test_invalid_threshold_arguments(option, value):
    with pytest.raises(SystemExit):
        pa.build_arg_parser().parse_args(
            ["--date", "2011-12-09", option, value])


def test_command_line_success_and_json_summary(spark, tmp_path):
    """CLI arguments affect the rules; stdout agrees with persisted output."""
    write_curated(spark, tmp_path, [
        ("H1", HISTORY_DAY, 100), ("H2", HISTORY_DAY, 200),
        ("H3", HISTORY_DAY, 300), ("SMALL", DAY, 300),
        ("STAT", DAY, 450), ("BOTH", DAY, 1500),
    ])
    done = run_command_line(
        tmp_path, DAY,
        ["--sigma-multiplier", "2", "--amount-threshold", "1000"])
    assert done.returncode == pa.EXIT_OK, done.stderr[-2000:]
    summary = command_line_summary(done.stdout)
    assert summary["status"] == "SUCCESS"
    assert summary["first_day"] == DAY.isoformat()
    assert summary["last_day"] == DAY.isoformat()
    assert summary["days"] == 1
    assert summary["invoices_evaluated"] == 3
    assert summary["anomalies"] == 2
    assert summary["above_statistical_count"] == 2
    assert summary["above_fixed_count"] == 1

    metrics = read_metrics(tmp_path)
    assert metrics["sigma_multiplier"] == 2
    assert metrics["statistical_threshold"] == 400
    assert metrics["fixed_threshold"] == "1000.000"
    for key in ("invoices_evaluated", "anomalies",
                "above_statistical_count", "above_fixed_count"):
        assert metrics[key] == summary[key]
    assert {row["InvoiceNo"] for row in
            read_audit(spark, tmp_path).collect()} == {"STAT", "BOTH"}


def test_command_line_missing_input_exit_code(tmp_path):
    """Missing input reports exit 1 and a JSON failure without audit output."""
    done = run_command_line(tmp_path, DAY)
    assert done.returncode == pa.EXIT_BAD_INPUT, done.stderr[-2000:]
    summary = command_line_summary(done.stdout)
    assert summary["status"] == "MISSING_INPUT"
    assert summary["first_day"] == DAY.isoformat()
    assert summary["last_day"] == DAY.isoformat()
    assert not (tmp_path / "audit").exists()


# ---------------------------------------------------------------------------
# Additional path, validation, metrics and empty-directory coverage
# ---------------------------------------------------------------------------

def line(invoice, customer, invoice_day, total="10.000", quantity=1,
         country="United Kingdom"):
    return (invoice, customer, country, invoice_day, quantity, Decimal(total))


def frame(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def orders(spark, rows):
    return pa.aggregate_orders(frame(spark, rows))


def write_feature_curated(spark, root, rows):
    df = frame(spark, rows)
    (df.withColumn("year", F.date_format("InvoiceDay", "yyyy"))
     .withColumn("month", F.date_format("InvoiceDay", "MM"))
     .withColumn("day", F.date_format("InvoiceDay", "dd"))
     .write.mode("overwrite").partitionBy("year", "month", "day")
     .parquet(str(root / "curated")))


def read_anomalies(spark, root, day):
    path = root / "audit" / "anomalies" / f"dt={day.isoformat()}"
    return {r["InvoiceNo"]: r for r in spark.read.parquet(str(path)).collect()}


def history():
    return [
        line("1", "A", date(2011, 12, 1), "10.000"),
        line("2", "B", date(2011, 12, 2), "20.000"),
        line("3", "C", date(2011, 12, 5), "30.000"),
        line("4", "D", date(2011, 12, 6), "40.000"),
    ]


def test_paths_and_days():
    paths = pa.data_paths("root")
    assert paths["curated"].endswith("curated")
    assert paths["anomalies"].endswith(os.path.join("audit", "anomalies"))
    assert pa.curated_partition(paths["curated"], DAY).endswith(
        os.path.join("year=2011", "month=12", "day=09"))
    assert pa.days_between(date(2011, 12, 7), DAY) == [
        date(2011, 12, 7), date(2011, 12, 8), DAY]


def test_aggregate_orders_uses_exact_line_totals(spark):
    result = {row["InvoiceNo"]: row for row in orders(spark, [
        line("1", "A", DAY, "10.125", 2),
        line("1", "A", DAY, "4.875", 3),
        line("2", "B", date(2011, 12, 8), "7.000", 1),
    ]).collect()}
    assert result["1"]["OrderTotal"] == Decimal("15.000")
    assert result["1"]["LineCount"] == 2
    assert result["1"]["TotalQuantity"] == 5
    assert result["1"]["_day_count"] == 1
    assert result["1"]["_customer_count"] == 1


def test_invalid_rows_and_invalid_orders_are_detected(spark):
    good = line("1", "A", DAY)
    assert pa.invalid_rows(frame(spark, [good])).count() == 0
    for bad in [(None, "A", "UK", DAY, 1, Decimal("1")),
                (" ", "A", "UK", DAY, 1, Decimal("1")),
                ("1", None, "UK", DAY, 1, Decimal("1")),
                ("1", "A", "UK", None, 1, Decimal("1")),
                ("1", "A", "UK", DAY, 0, Decimal("1")),
                ("1", "A", "UK", DAY, 1, Decimal("0"))]:
        assert pa.invalid_rows(frame(spark, [bad])).count() == 1

    spanning_customer = orders(spark, [
        line("same", "A", DAY), line("same", "B", DAY)])
    spanning_day = orders(spark, [
        line("same", "A", date(2011, 12, 8)), line("same", "A", DAY)])
    assert pa.invalid_orders(spanning_customer).count() == 1
    assert pa.invalid_orders(spanning_day).count() == 1


def test_metrics_cover_empty_and_flagged_invoices(spark):
    invoice_orders = orders(spark, [
        line("h1", "A", date(2011, 12, 7), "10.000"),
        line("h2", "B", date(2011, 12, 8), "20.000"),
        line("today", "C", DAY, "6000.000"),
    ])
    thresholds = pa.compute_thresholds(invoice_orders, DAY)
    metrics = pa.compute_metrics(
        pa.flag_anomalies(invoice_orders, thresholds, DAY), thresholds)
    assert metrics["invoices_evaluated"] == 1
    assert metrics["anomalies"] == 1
    assert metrics["above_fixed_count"] == 1
    assert metrics["anomaly_rate"] == 1.0
    assert metrics["history_first_day"] == "2011-12-07"
    assert metrics["fixed_threshold"] == "5000.000"


def test_end_to_end_writes_flags_and_metrics(spark, tmp_path):
    process_day = date(2011, 12, 6)
    write_feature_curated(spark, tmp_path, history())
    code, summary = pa.run(spark, [process_day], str(tmp_path))
    assert code == pa.EXIT_OK
    summary.pop("duration_seconds", None)
    assert summary == {
        "job": "pyspark_anomalies", "first_day": "2011-12-06",
        "last_day": "2011-12-06", "status": "SUCCESS", "days": 1,
        "skipped_days": 0, "invoices_evaluated": 1, "anomalies": 0,
        "above_statistical_count": 0, "above_fixed_count": 0,
    }
    assert read_anomalies(spark, tmp_path, process_day) == {}
    metrics = json.loads((tmp_path / "audit" / "dq_metrics" / "dt=2011-12-06"
                          / "anomalies.json").read_text())
    assert metrics["status"] == "SUCCESS"
    assert metrics["invoices_evaluated"] == 1
    assert metrics["history_invoices"] == 3


def test_empty_partition_fails_the_gate(spark, tmp_path):
    write_feature_curated(spark, tmp_path, history()[:-1])
    # A landing process can create a partition folder before writing rows.
    # The job must not silently report success for that empty input day.
    (tmp_path / "curated" / "year=2011" / "month=12" / "day=06").mkdir(
        parents=True)
    code, summary = pa.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == pa.EXIT_DQ_GATE
    assert summary["status"] == "EMPTY_CURATED"
    assert summary["empty_days"] == ["2011-12-06"]

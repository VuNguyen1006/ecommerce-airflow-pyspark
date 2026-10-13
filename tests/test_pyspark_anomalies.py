"""Tests for ``scripts/pyspark_anomalies.py``. Run with ``pytest tests/``.

The unit tests use small typed curated DataFrames.  The integration tests
write the same Parquet partition layout produced by ``pyspark_clean.py``.
"""

import json
import os
import subprocess
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import pyspark_anomalies as anomalies  # noqa: E402

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

DAY = date(2011, 12, 9)
SCHEMA = T.StructType([
    T.StructField("InvoiceNo", T.StringType()),
    T.StructField("CustomerID", T.StringType()),
    T.StructField("Country", T.StringType()),
    T.StructField("InvoiceDay", T.DateType()),
    T.StructField("Quantity", T.IntegerType()),
    T.StructField("LineTotal", T.DecimalType(18, 3)),
])


@pytest.fixture(scope="session")
def spark():
    session = anomalies.build_spark("test_pyspark_anomalies")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


def line(invoice, customer, invoice_day, total="10.000", quantity=1,
         country="United Kingdom"):
    return (invoice, customer, country, invoice_day, quantity, Decimal(total))


def frame(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def orders(spark, rows):
    return anomalies.aggregate_orders(frame(spark, rows))


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_paths_and_days():
    paths = anomalies.data_paths("root")
    assert paths["curated"].endswith("curated")
    assert paths["anomalies"].endswith(os.path.join("audit", "anomalies"))
    assert anomalies.curated_partition(paths["curated"], DAY).endswith(
        os.path.join("year=2011", "month=12", "day=09"))
    assert anomalies.days_between(date(2011, 12, 7), DAY) == [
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


def test_thresholds_use_only_strictly_prior_history(spark):
    values = [
        line("1", "A", date(2011, 12, 6), "10.000"),
        line("2", "B", date(2011, 12, 7), "20.000"),
        line("3", "C", date(2011, 12, 8), "30.000"),
        line("4", "D", DAY, "999.000"),
    ]
    result = anomalies.compute_thresholds(orders(spark, values), DAY).first()
    assert result["history_invoices"] == 3
    assert result["history_first_day"] == date(2011, 12, 6)
    assert result["history_last_day"] == date(2011, 12, 8)
    assert result["history_mean"] == pytest.approx(20.0)
    assert result["history_stddev"] == pytest.approx(10.0)
    assert result["threshold_status"] == anomalies.READY
    assert result["statistical_threshold"] == pytest.approx(50.0)


@pytest.mark.parametrize("history, expected", [
    ([line("1", "A", date(2011, 12, 8), "10.000")],
     anomalies.INSUFFICIENT_HISTORY),
    ([line("1", "A", date(2011, 12, 7), "10.000"),
      line("2", "B", date(2011, 12, 8), "10.000")],
     anomalies.ZERO_VARIANCE),
])
def test_threshold_fallback_statuses(spark, history, expected):
    result = anomalies.compute_thresholds(
        orders(spark, history + [line("today", "C", DAY)]), DAY).first()
    assert result["threshold_status"] == expected
    assert result["statistical_threshold"] is None


def test_flagging_records_statistical_fixed_and_combined_reasons(spark):
    rows = [
        line("h1", "A", date(2011, 12, 6), "10.000"),
        line("h2", "B", date(2011, 12, 7), "20.000"),
        line("h3", "C", date(2011, 12, 8), "30.000"),
        line("normal", "D", DAY, "40.000"),
        line("stat", "E", DAY, "60.000"),
        line("fixed", "F", DAY, "150.000"),
    ]
    invoice_orders = orders(spark, rows)
    thresholds = anomalies.compute_thresholds(invoice_orders, DAY)
    result = {r["InvoiceNo"]: r for r in anomalies.flag_anomalies(
        invoice_orders, thresholds, DAY, Decimal("100.000")).collect()}
    assert result["normal"]["is_anomaly"] is False
    assert result["stat"]["anomaly_reason"] == "above_mean_sigma"
    assert result["fixed"]["anomaly_reason"] == (
        "above_mean_sigma,above_fixed_amount")
    assert result["fixed"]["currency"] == anomalies.CURRENCY


def test_fixed_threshold_works_without_sufficient_history(spark):
    invoice_orders = orders(spark, [
        line("history", "A", date(2011, 12, 8), "10.000"),
        line("today", "B", DAY, "100.001"),
    ])
    evaluated = anomalies.flag_anomalies(
        invoice_orders, anomalies.compute_thresholds(invoice_orders, DAY), DAY,
        Decimal("100.000")).first()
    assert evaluated["threshold_status"] == anomalies.INSUFFICIENT_HISTORY
    assert evaluated["above_statistical_threshold"] is False
    assert evaluated["above_fixed_threshold"] is True
    assert evaluated["anomaly_reason"] == "above_fixed_amount"


def test_invalid_rows_and_invalid_orders_are_detected(spark):
    good = line("1", "A", DAY)
    assert anomalies.invalid_rows(frame(spark, [good])).count() == 0
    for bad in [(None, "A", "UK", DAY, 1, Decimal("1")),
                (" ", "A", "UK", DAY, 1, Decimal("1")),
                ("1", None, "UK", DAY, 1, Decimal("1")),
                ("1", "A", "UK", None, 1, Decimal("1")),
                ("1", "A", "UK", DAY, 0, Decimal("1")),
                ("1", "A", "UK", DAY, 1, Decimal("0"))]:
        assert anomalies.invalid_rows(frame(spark, [bad])).count() == 1

    spanning_customer = orders(spark, [
        line("same", "A", DAY), line("same", "B", DAY)])
    spanning_day = orders(spark, [
        line("same", "A", date(2011, 12, 8)), line("same", "A", DAY)])
    assert anomalies.invalid_orders(spanning_customer).count() == 1
    assert anomalies.invalid_orders(spanning_day).count() == 1


def test_metrics_cover_empty_and_flagged_invoices(spark):
    invoice_orders = orders(spark, [
        line("h1", "A", date(2011, 12, 7), "10.000"),
        line("h2", "B", date(2011, 12, 8), "20.000"),
        line("today", "C", DAY, "6000.000"),
    ])
    thresholds = anomalies.compute_thresholds(invoice_orders, DAY)
    metrics = anomalies.compute_metrics(
        anomalies.flag_anomalies(invoice_orders, thresholds, DAY), thresholds)
    assert metrics["invoices_evaluated"] == 1
    assert metrics["anomalies"] == 1
    assert metrics["above_fixed_count"] == 1
    assert metrics["anomaly_rate"] == 1.0
    assert metrics["history_first_day"] == "2011-12-07"
    assert metrics["fixed_threshold"] == "5000.000"


# ---------------------------------------------------------------------------
# End-to-end tests
# ---------------------------------------------------------------------------

def write_curated(spark, root, rows):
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


def test_end_to_end_writes_flags_and_metrics(spark, tmp_path):
    process_day = date(2011, 12, 6)
    write_curated(spark, tmp_path, history())
    code, summary = anomalies.run(spark, [process_day], str(tmp_path))
    assert code == anomalies.EXIT_OK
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


def test_rerun_is_idempotent_and_leaves_other_days(spark, tmp_path):
    rows = history() + [line("big", "E", DAY, "6000.000")]
    write_curated(spark, tmp_path, rows)
    days = [date(2011, 12, 5), DAY]
    assert anomalies.run(spark, days, str(tmp_path), single_day=False)[0] == 0
    before = read_anomalies(spark, tmp_path, days[0])
    assert anomalies.run(spark, [DAY], str(tmp_path))[0] == 0
    assert anomalies.run(spark, [DAY], str(tmp_path))[0] == 0
    assert read_anomalies(spark, tmp_path, days[0]) == before
    assert set(read_anomalies(spark, tmp_path, DAY)) == {"big"}


def test_missing_partition_and_range_skip(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    code, summary = anomalies.run(spark, [date(2011, 12, 3)], str(tmp_path))
    assert code == anomalies.EXIT_BAD_INPUT
    assert summary["status"] == "MISSING_INPUT"
    code, summary = anomalies.run(
        spark, anomalies.days_between(date(2011, 12, 1), date(2011, 12, 6)),
        str(tmp_path), single_day=False)
    assert code == anomalies.EXIT_OK
    assert summary["days"] == 4
    assert summary["skipped_days"] == 2


def test_invalid_curated_and_incompatible_schema_fail_without_output(spark, tmp_path):
    invalid = history() + [line("bad", "E", date(2011, 12, 6), "0.000")]
    write_curated(spark, tmp_path, invalid)
    code, summary = anomalies.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == anomalies.EXIT_DQ_GATE
    assert summary["status"] == "INVALID_CURATED"
    assert not (tmp_path / "audit").exists()

    schema_root = tmp_path / "schema"
    spark.createDataFrame([("1",)], "InvoiceNo string").write.parquet(
        str(schema_root / "curated" / "year=2011" / "month=12" / "day=06"))
    code, summary = anomalies.run(spark, [date(2011, 12, 6)], str(schema_root))
    assert code == anomalies.EXIT_BAD_INPUT
    assert summary["status"] == "INVALID_SCHEMA"


def test_empty_partition_fails_the_gate(spark, tmp_path):
    write_curated(spark, tmp_path, history()[:-1])
    # A landing process can create a partition folder before writing rows.
    # The job must not silently report success for that empty input day.
    (tmp_path / "curated" / "year=2011" / "month=12" / "day=06").mkdir(
        parents=True)
    code, summary = anomalies.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == anomalies.EXIT_DQ_GATE
    assert summary["status"] == "EMPTY_CURATED"
    assert summary["empty_days"] == ["2011-12-06"]


def test_inconsistent_invoice_fails_the_gate(spark, tmp_path):
    write_curated(spark, tmp_path, [
        line("same", "A", date(2011, 12, 5), "10.000"),
        line("same", "B", date(2011, 12, 6), "20.000"),
    ])
    code, summary = anomalies.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == anomalies.EXIT_DQ_GATE
    assert summary["status"] == "INVALID_ORDERS"


def test_arguments():
    parser = anomalies.build_arg_parser()
    args = parser.parse_args(["--date", "2011-12-09"])
    assert anomalies.resolve_days(args, parser) == [DAY]
    assert args.sigma_multiplier == anomalies.DEFAULT_SIGMA_MULTIPLIER
    assert args.amount_threshold == anomalies.DEFAULT_AMOUNT_THRESHOLD
    for bad in (["--start-date", "2011-12-01"],
                ["--start-date", "2011-12-05", "--end-date", "2011-12-01"],
                ["--date", "2011-12-01", "--end-date", "2011-12-02"],
                ["--date", "2011-12-01", "--sigma-multiplier", "0"],
                ["--date", "2011-12-01", "--amount-threshold", "1.0001"],
                ["--date", "not-a-date"], []):
        with pytest.raises(SystemExit):
            args = parser.parse_args(bad)
            anomalies.resolve_days(args, parser)


def test_command_line_exit_code_and_summary(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    command = [sys.executable, str(ROOT / "scripts" / "pyspark_anomalies.py"),
               "--date", "2011-12-06", "--data-root", str(tmp_path)]
    done = subprocess.run(command, capture_output=True, text=True, cwd=ROOT,
                          timeout=300)
    assert done.returncode == 0, done.stderr
    summary = json.loads(done.stdout.strip().splitlines()[-1])
    assert summary["status"] == "SUCCESS"
    assert summary["invoices_evaluated"] == 1

    command[command.index("2011-12-06")] = "2011-12-03"
    done = subprocess.run(command, capture_output=True, text=True, cwd=ROOT,
                          timeout=300)
    assert done.returncode == anomalies.EXIT_BAD_INPUT

"""Tests for scripts/pyspark_rfm.py. Run with: pytest tests/

The unit tests build tiny curated DataFrames by hand. The end-to-end tests
write curated Parquet in the layout of pyspark_clean.py and check what lands
in analytics/rfm_daily/ and audit/dq_metrics/.
"""

import json
import os
import subprocess
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import pyspark_rfm as rfm  # noqa: E402

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

DAY = date(2011, 12, 9)

SCHEMA = T.StructType([
    T.StructField("InvoiceNo", T.StringType()),
    T.StructField("CustomerID", T.StringType()),
    T.StructField("InvoiceDay", T.DateType()),
    T.StructField("Quantity", T.IntegerType()),
    T.StructField("LineTotal", T.DecimalType(18, 3)),
])


@pytest.fixture(scope="session")
def spark():
    session = rfm.build_spark("test_pyspark_rfm")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


def line(invoice, customer, day, total="10.000", quantity=1):
    return (invoice, customer, day, quantity, Decimal(total))


def frame(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def by_customer(spark, rows, day=DAY, **kwargs):
    result = rfm.compute_rfm(frame(spark, rows), day, **kwargs).collect()
    return {r["CustomerID"]: r for r in result}


# ---------------------------------------------------------------------------
# Unit tests
# ---------------------------------------------------------------------------

def test_recency_frequency_monetary(spark):
    rows = [
        line("1", "A", date(2011, 12, 1), "10.500"),
        line("1", "A", date(2011, 12, 1), "4.500"),  # same invoice
        line("2", "A", date(2011, 12, 5), "20.000"),
        line("3", "B", date(2011, 12, 9), "7.250"),
    ]
    result = by_customer(spark, rows)
    assert result["A"]["Recency"] == 4
    assert result["A"]["Frequency"] == 2  # distinct invoices, not lines
    assert result["A"]["Monetary"] == Decimal("35.000")
    assert result["A"]["last_invoice_day"] == date(2011, 12, 5)
    assert result["B"]["Recency"] == 0
    assert result["B"]["Frequency"] == 1
    assert result["B"]["snapshot_date"] == DAY
    assert result["B"]["currency"] == "GBP"


def test_future_invoices_do_not_change_the_snapshot(spark):
    rows = [
        line("1", "A", date(2011, 12, 1)),
        line("2", "A", date(2011, 12, 20), "999.000"),
        line("3", "C", date(2011, 12, 15)),
    ]
    result = by_customer(spark, rows)
    assert set(result) == {"A"}  # C has not ordered yet on the snapshot day
    assert result["A"]["Frequency"] == 1
    assert result["A"]["Monetary"] == Decimal("10.000")


def test_scores_rank_customers_and_ties_share_a_score(spark):
    rows = []
    for n in range(1, 11):  # customer n: n invoices of n pounds, n days old
        for i in range(n):
            rows.append(line(f"{n}-{i}", f"C{n:02d}",
                             date(2011, 12, 9 - (n - 1) % 9), str(n)))
    result = by_customer(spark, rows)
    assert result["C10"]["f_score"] == 5
    assert result["C01"]["f_score"] == 1
    assert result["C10"]["m_score"] == 5
    assert result["C01"]["r_score"] >= 4  # ordered today, most recent
    assert all(1 <= r[c] <= 5 for r in result.values()
               for c in ("r_score", "f_score", "m_score"))

    tied = by_customer(spark, [line(f"{n}", f"T{n}", DAY) for n in range(4)])
    assert len({r["f_score"] for r in tied.values()}) == 1
    assert len({r["r_score"] for r in tied.values()}) == 1


def test_recent_customer_scores_higher_than_old_one(spark):
    rows = [line("1", "NEW", DAY), line("2", "OLD", date(2010, 12, 1))]
    result = by_customer(spark, rows)
    assert result["NEW"]["r_score"] > result["OLD"]["r_score"]


def test_rfm_score_concatenates_scores(spark):
    result = by_customer(spark, [line("1", "A", DAY)])["A"]
    assert result["rfm_score"] == (
        f"{result['r_score']}{result['f_score']}{result['m_score']}")


@pytest.mark.parametrize("recency, expected", [(90, False), (91, True)])
def test_inactive_flag_uses_the_threshold(spark, recency, expected):
    rows = [line("1", "A", date.fromordinal(DAY.toordinal() - recency))]
    assert by_customer(spark, rows)["A"]["is_inactive"] is expected
    assert by_customer(spark, rows, inactive_days=recency + 5
                       )["A"]["is_inactive"] is False


@pytest.mark.parametrize("r, f, expected", [
    (5, 5, rfm.CHAMPIONS), (4, 4, rfm.CHAMPIONS),
    (3, 5, rfm.LOYAL), (5, 1, rfm.NEW_OR_PROMISING),
    (1, 4, rfm.AT_RISK), (2, 3, rfm.AT_RISK),
    (1, 1, rfm.LOST), (2, 2, rfm.LOST),
    (3, 3, rfm.NEEDS_ATTENTION), (4, 3, rfm.NEEDS_ATTENTION),
])
def test_segments(spark, r, f, expected):
    df = spark.createDataFrame([(r, f)], "r int, f int")
    row = df.select(rfm.segment_of(df.r, df.f).alias("s")).collect()[0]
    assert row["s"] == expected


def test_invalid_rows_are_detected(spark):
    good = line("1", "A", DAY)
    assert frame(spark, [good]).transform(rfm.invalid_rows).count() == 0
    for bad in [("1", None, DAY, 1, Decimal("1")),
                (" ", "A", DAY, 1, Decimal("1")),
                ("1", "A", None, 1, Decimal("1")),
                ("1", "A", DAY, 0, Decimal("1")),
                ("1", "A", DAY, 1, Decimal("-1"))]:
        assert rfm.invalid_rows(frame(spark, [bad])).count() == 1


# ---------------------------------------------------------------------------
# End-to-end tests
# ---------------------------------------------------------------------------

def write_curated(spark, root, rows):
    """Write curated Parquet partitioned like pyspark_clean.py."""
    df = frame(spark, rows)
    from pyspark.sql import functions as F
    (df.withColumn("year", F.date_format("InvoiceDay", "yyyy"))
     .withColumn("month", F.date_format("InvoiceDay", "MM"))
     .withColumn("day", F.date_format("InvoiceDay", "dd"))
     .write.mode("overwrite").partitionBy("year", "month", "day")
     .parquet(str(root / "curated")))


def read_rfm(spark, root, day):
    path = root / "analytics" / "rfm_daily" / f"dt={day.isoformat()}"
    return {r["CustomerID"]: r for r in spark.read.parquet(str(path)).collect()}


def history():
    return [
        line("1", "A", date(2011, 12, 1), "10.000"),
        line("2", "B", date(2011, 12, 2), "20.000"),
        line("3", "A", date(2011, 12, 5), "30.000"),
        line("4", "C", date(2011, 12, 6), "40.000"),
    ]


def test_end_to_end_one_day(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    code, summary = rfm.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == rfm.EXIT_OK
    assert summary["status"] == "SUCCESS"
    assert summary["customers"] == 3

    result = read_rfm(spark, tmp_path, date(2011, 12, 6))
    assert result["A"]["Frequency"] == 2
    assert result["A"]["Monetary"] == Decimal("40.000")
    assert result["A"]["Recency"] == 1

    metrics = json.loads((tmp_path / "audit" / "dq_metrics" / "dt=2011-12-06"
                          / "rfm.json").read_text())
    assert metrics["status"] == "SUCCESS"
    assert metrics["customers"] == 3
    assert metrics["invoices"] == 4
    assert metrics["revenue"] == 100.0
    assert sum(metrics["customers_by_segment"].values()) == 3


def test_rerun_is_idempotent_and_leaves_other_days(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    days = [date(2011, 12, 5), date(2011, 12, 6)]
    assert rfm.run(spark, days, str(tmp_path), single_day=False)[0] == 0
    before = read_rfm(spark, tmp_path, days[0])
    assert rfm.run(spark, [days[1]], str(tmp_path))[0] == 0
    assert rfm.run(spark, [days[1]], str(tmp_path))[0] == 0
    assert read_rfm(spark, tmp_path, days[0]) == before
    assert len(read_rfm(spark, tmp_path, days[1])) == 3


def test_missing_partition_is_an_input_error(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    code, summary = rfm.run(spark, [date(2011, 12, 3)], str(tmp_path))
    assert code == rfm.EXIT_BAD_INPUT
    assert summary["status"] == "MISSING_INPUT"
    assert not (tmp_path / "analytics").exists()


def test_range_skips_days_without_partition(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    code, summary = rfm.run(spark, rfm.days_between(
        date(2011, 12, 1), date(2011, 12, 6)), str(tmp_path),
        single_day=False)
    assert code == rfm.EXIT_OK
    assert summary["days"] == 4
    assert summary["skipped_days"] == 2


def test_invalid_curated_writes_nothing(spark, tmp_path):
    bad = history() + [("9", "D", date(2011, 12, 6), 0, Decimal("5"))]
    write_curated(spark, tmp_path, bad)
    code, summary = rfm.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == rfm.EXIT_INVALID_DATA
    assert summary["status"] == "INVALID_CURATED"
    assert not (tmp_path / "analytics").exists()


def test_incompatible_schema_is_an_input_error(spark, tmp_path):
    spark.createDataFrame([("1",)], "InvoiceNo string").write.parquet(
        str(tmp_path / "curated" / "year=2011" / "month=12" / "day=06"))
    code, summary = rfm.run(spark, [date(2011, 12, 6)], str(tmp_path))
    assert code == rfm.EXIT_BAD_INPUT
    assert summary["status"] == "INVALID_SCHEMA"


def test_arguments():
    parser = rfm.build_arg_parser()
    args = parser.parse_args(["--date", "2011-12-09"])
    assert rfm.resolve_days(args, parser) == [DAY]
    assert args.inactive_days == rfm.DEFAULT_INACTIVE_DAYS
    args = parser.parse_args(["--start-date", "2011-12-01",
                              "--end-date", "2011-12-03"])
    assert len(rfm.resolve_days(args, parser)) == 3
    for bad in (["--start-date", "2011-12-01"],
                ["--start-date", "2011-12-05", "--end-date", "2011-12-01"],
                ["--date", "2011-12-01", "--end-date", "2011-12-02"],
                ["--date", "2011-12-01", "--inactive-days", "-1"],
                ["--date", "nope"], []):
        with pytest.raises(SystemExit):
            args = parser.parse_args(bad)
            rfm.resolve_days(args, parser)


def test_command_line_exit_code_and_summary(spark, tmp_path):
    write_curated(spark, tmp_path, history())
    cmd = [sys.executable, str(ROOT / "scripts" / "pyspark_rfm.py"),
           "--date", "2011-12-06", "--data-root", str(tmp_path)]
    done = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT)
    assert done.returncode == 0, done.stderr
    summary = json.loads(done.stdout.strip().splitlines()[-1])
    assert summary["status"] == "SUCCESS"
    assert summary["customers"] == 3

    cmd[cmd.index("2011-12-06")] = "2011-12-03"
    done = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT)
    assert done.returncode == 1

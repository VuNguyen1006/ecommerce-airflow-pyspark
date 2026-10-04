"""Tests for scripts/pyspark_clean.py. Run with: pytest tests/

The unit tests build tiny DataFrames by hand, one per cleaning rule. The
end-to-end tests write small raw files in the layout of split_raw_by_day.py
and check what lands in curated/, audit/rejected/ and audit/dq_metrics/.
"""

import json
import os
import subprocess
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import pyspark_clean as pc  # noqa: E402

# createDataFrame() starts Python workers; they must run the same Python as
# the test (otherwise Spark may pick another "python3": version mismatch).
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

HEADER = ("InvoiceNo,StockCode,Description,Quantity,InvoiceDate,"
          "UnitPrice,CustomerID,Country")

GOOD = {
    "InvoiceNo": "581475",
    "StockCode": "22596",
    "Description": "CHRISTMAS STAR WISH LIST CHALKBOARD",
    "Quantity": "36",
    "InvoiceDate": "12/9/2011 12:39",
    "UnitPrice": "0.39",
    "CustomerID": "13069",
    "Country": "United Kingdom",
}
DAY = date(2011, 12, 9)


@pytest.fixture(scope="session")
def spark():
    session = pc.build_spark("test_pyspark_clean")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


def raw_df(spark, rows, dt=DAY):
    """Raw rows as read_raw() returns them: strings, plus the dt column."""
    schema = T.StructType(pc.RAW_SCHEMA.fields
                          + [T.StructField("dt", T.DateType())])
    data = [tuple(row.get(c) for c in pc.RAW_COLUMNS) + (None, dt)
            for row in rows]
    return spark.createDataFrame(data, schema)


def classify(spark, rows, **kwargs):
    return pc.clean_transactions(raw_df(spark, rows), **kwargs).collect()


def reason_of(spark, **changes):
    """Reject reason of GOOD with some fields changed (None = clean)."""
    return classify(spark, [{**GOOD, **changes}])[0]["reject_reason"]


# ---------------------------------------------------------------------------
# Unit tests: parsing and cleaning rules
# ---------------------------------------------------------------------------

def test_clean_row_is_typed(spark):
    row = classify(spark, [GOOD])[0]
    assert row["reject_reason"] is None
    assert row["Quantity"] == 36
    assert row["UnitPrice"] == Decimal("0.390")
    assert row["LineTotal"] == Decimal("14.040")  # exact, no float error
    assert row["InvoiceDate"] == datetime(2011, 12, 9, 12, 39)
    assert row["InvoiceDay"] == DAY
    assert row["CustomerID"] == "13069"


def test_strings_are_trimmed_and_codes_upper_cased(spark):
    row = classify(spark, [{**GOOD, "StockCode": " 85123a ",
                            "Description": "  ", "Country": " France "}])[0]
    assert row["reject_reason"] is None
    assert row["StockCode"] == "85123A"
    assert row["Description"] is None  # blank -> null, not rejected
    assert row["Country"] == "France"


def test_customer_id_saved_as_float_by_pandas_is_accepted(spark):
    row = classify(spark, [{**GOOD, "CustomerID": "13069.0"}])[0]
    assert row["reject_reason"] is None
    assert row["CustomerID"] == "13069"


def test_iso_timestamp_is_accepted(spark):
    assert reason_of(spark, InvoiceDate="2011-12-09 12:39:00") is None
    assert reason_of(spark, InvoiceDate="2011-12-09 12:39") is None


@pytest.mark.parametrize("changes, expected", [
    ({"InvoiceDate": "not-a-date"}, pc.INVALID_INVOICE_DATE),
    ({"InvoiceDate": "13/45/2011 8:00"}, pc.INVALID_INVOICE_DATE),
    ({"InvoiceDate": "12/8/2011 12:39"}, pc.DATE_PARTITION_MISMATCH),
    ({"InvoiceNo": None}, pc.MISSING_INVOICE_NO),
    ({"CustomerID": None}, pc.MISSING_CUSTOMER_ID),
    ({"CustomerID": "   "}, pc.MISSING_CUSTOMER_ID),
    ({"CustomerID": "ABC12"}, pc.INVALID_CUSTOMER_ID),
    ({"CustomerID": "13069.5"}, pc.INVALID_CUSTOMER_ID),
    ({"InvoiceNo": "C581476", "Quantity": "-36"}, pc.CANCELLED_INVOICE),
    ({"InvoiceNo": "A563185", "Quantity": "1"}, pc.ADJUSTMENT_INVOICE),
    ({"StockCode": None}, pc.MISSING_STOCK_CODE),
    ({"Quantity": "1.5"}, pc.INVALID_QUANTITY),
    ({"Quantity": "abc"}, pc.INVALID_QUANTITY),
    ({"Quantity": None}, pc.INVALID_QUANTITY),
    ({"Quantity": "0"}, pc.NON_POSITIVE_QUANTITY),
    ({"Quantity": "-5"}, pc.NON_POSITIVE_QUANTITY),
    ({"UnitPrice": "1,25"}, pc.INVALID_UNIT_PRICE),
    ({"UnitPrice": None}, pc.INVALID_UNIT_PRICE),
    ({"UnitPrice": "0"}, pc.NON_POSITIVE_UNIT_PRICE),
    ({"UnitPrice": "-11062.06"}, pc.NON_POSITIVE_UNIT_PRICE),
    ({"StockCode": "POST"}, pc.NON_PRODUCT_CODE),
    ({"StockCode": "m"}, pc.NON_PRODUCT_CODE),
    ({"StockCode": "BANK CHARGES"}, pc.NON_PRODUCT_CODE),
    ({"StockCode": "gift_0001_20"}, pc.NON_PRODUCT_CODE),
    ({"StockCode": "DCGS0003"}, None),  # a real product
    ({"StockCode": "85123A"}, None),
])
def test_reject_reason(spark, changes, expected):
    assert reason_of(spark, **changes) == expected


def test_first_broken_rule_wins(spark):
    # A guest cancellation counts once, as missing_customer_id.
    assert reason_of(spark, InvoiceNo="C581476", Quantity="-1",
                     CustomerID=None) == pc.MISSING_CUSTOMER_ID


def test_keep_non_product_option(spark):
    rows = classify(spark, [{**GOOD, "StockCode": "POST"}],
                    keep_non_product=True)
    assert rows[0]["reject_reason"] is None


def test_exact_duplicates_keep_one_copy(spark):
    other = {**GOOD, "StockCode": "22597"}
    guest = {**GOOD, "CustomerID": None}
    rows = classify(spark, [GOOD, GOOD, GOOD, other, guest, guest])
    reasons = sorted(str(r["reject_reason"]) for r in rows)
    assert reasons == sorted(["None", "None", pc.DUPLICATE_ROW,
                              pc.DUPLICATE_ROW, pc.MISSING_CUSTOMER_ID,
                              pc.MISSING_CUSTOMER_ID])


def test_curated_rows_schema_and_partitions(spark):
    classified = pc.clean_transactions(
        raw_df(spark, [GOOD, {**GOOD, "CustomerID": None}]))
    curated = pc.curated_rows(classified)
    assert curated.columns == pc.CURATED_COLUMNS + pc.PARTITION_COLUMNS
    row = curated.collect()
    assert len(row) == 1
    assert (row[0]["year"], row[0]["month"], row[0]["day"]) == (
        "2011", "12", "09")


def test_rejected_rows_keep_raw_values(spark):
    bad = {**GOOD, "Quantity": " abc "}
    rejected = pc.rejected_rows(
        pc.clean_transactions(raw_df(spark, [GOOD, bad]))).collect()
    assert len(rejected) == 1
    assert rejected[0]["Quantity"] == " abc "
    assert rejected[0]["reject_reason"] == pc.INVALID_QUANTITY
    assert rejected[0]["dt"] == "2011-12-09"


# ---------------------------------------------------------------------------
# Unit tests: metrics and gate
# ---------------------------------------------------------------------------

def test_metrics_add_up(spark):
    rows = [GOOD, GOOD, {**GOOD, "StockCode": "22597"},
            {**GOOD, "CustomerID": None}, {**GOOD, "Quantity": "x"}]
    classified = pc.clean_transactions(raw_df(spark, rows))
    metrics = pc.compute_metrics(classified, [DAY])["2011-12-09"]
    assert metrics["rows_read"] == 5
    assert metrics["rows_clean"] == 2
    assert metrics["rows_rejected"] == 3
    assert metrics["rows_clean"] + metrics["rows_rejected"] == 5
    assert metrics["rejected_by_reason"] == {
        pc.DUPLICATE_ROW: 1, pc.INVALID_QUANTITY: 1,
        pc.MISSING_CUSTOMER_ID: 1}
    assert metrics["format_errors"] == 1
    assert metrics["format_error_rate"] == 0.2
    assert metrics["reject_rate"] == 0.6
    assert metrics["clean_invoices"] == 1
    assert metrics["clean_customers"] == 1
    assert metrics["clean_revenue"] == 28.08


def _metrics(read, clean, format_errors=0):
    return {"rows_read": read, "rows_clean": clean,
            "rows_rejected": read - clean, "format_errors": format_errors,
            "reject_rate": (read - clean) / read if read else None,
            "format_error_rate": format_errors / read if read else None}


@pytest.mark.parametrize("day_metrics, fails", [
    (_metrics(1000, 120), False),        # 88% business rejects is normal
    (_metrics(1000, 990, 10), False),    # 1% format errors is the limit
    (_metrics(1000, 900, 11), True),     # above it: file looks broken
    (_metrics(1000, 40), True),          # 96% rejected overall
    (_metrics(10, 0), True),             # nothing usable
    (_metrics(0, 0), True),              # empty file
])
def test_gate(day_metrics, fails):
    failures = pc.gate_failures({"2011-12-09": day_metrics})
    assert bool(failures) is fails


# ---------------------------------------------------------------------------
# End-to-end: files in, files out
# ---------------------------------------------------------------------------

def csv_line(row):
    def field(value):
        if value and ("," in value or '"' in value):
            return '"' + value.replace('"', '""') + '"'  # Python csv style
        return value or ""
    return ",".join(field(row[c]) for c in pc.RAW_COLUMNS)


def write_raw(root, day, rows, header=HEADER, extra_lines=()):
    """Write one raw daily file like split_raw_by_day.py does."""
    folder = Path(root) / "raw" / f"dt={day.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    lines = [header] + [csv_line(r) for r in rows] + list(extra_lines)
    (folder / "transactions.csv").write_text("\n".join(lines) + "\n",
                                             encoding="utf-8")


def day_rows(day, n, customer="13069"):
    """``n`` distinct clean rows on ``day``."""
    stamp = f"{day.month}/{day.day}/{day.year} 10:00"
    return [{**GOOD, "InvoiceNo": f"5{day.day:02d}{i:03d}",
             "InvoiceDate": stamp, "CustomerID": customer}
            for i in range(n)]


def read_curated(spark, root):
    return spark.read.parquet(str(Path(root) / "curated"))


def test_end_to_end_one_day(spark, tmp_path):
    quoted = {**GOOD, "InvoiceNo": "581476",
              "Description": 'POPPY\'S "PLAYHOUSE", KITCHEN'}
    write_raw(tmp_path, DAY, [GOOD, quoted, {**GOOD, "CustomerID": None}],
              extra_lines=["581477,22596,TOO,MANY,FIELDS,HERE,1,2,3"])

    # 1 malformed row in 4 is 25%: above the default 1% gate, so relax it
    # here (test_gate_failure_writes_nothing covers the gate itself).
    code, summary = pc.run(spark, [DAY], str(tmp_path),
                           max_format_error_rate=0.5)

    assert code == pc.EXIT_OK
    assert summary["rows_read"] == 4
    assert summary["rows_clean"] == 2
    assert summary["rows_rejected"] == 2

    part = tmp_path / "curated" / "year=2011" / "month=12" / "day=09"
    assert part.is_dir()
    curated = read_curated(spark, tmp_path)
    assert curated.count() == 2
    descriptions = {r["Description"] for r in curated.collect()}
    assert 'POPPY\'S "PLAYHOUSE", KITCHEN' in descriptions
    assert dict(curated.dtypes)["UnitPrice"] == "decimal(10,3)"
    assert dict(curated.dtypes)["InvoiceDate"] == "timestamp"

    rejected = spark.read.parquet(str(tmp_path / "audit" / "rejected"))
    reasons = sorted(r["reject_reason"] for r in rejected.collect())
    assert reasons == [pc.MALFORMED_ROW, pc.MISSING_CUSTOMER_ID]

    metrics = json.loads((tmp_path / "audit" / "dq_metrics"
                          / "dt=2011-12-09" / "clean.json").read_text())
    assert metrics["status"] == "SUCCESS"
    assert metrics["rows_clean"] == 2
    assert metrics["rejected_by_reason"][pc.MALFORMED_ROW] == 1


def test_rerun_is_idempotent_and_leaves_other_days(spark, tmp_path):
    other_day = date(2011, 12, 8)
    write_raw(tmp_path, other_day, day_rows(other_day, 3))
    write_raw(tmp_path, DAY, day_rows(DAY, 5))
    pc.run(spark, [other_day], str(tmp_path))
    pc.run(spark, [DAY], str(tmp_path))
    pc.run(spark, [DAY], str(tmp_path))  # rerun: same result, no doubles

    counts = {r["day"]: r["count"] for r in
              read_curated(spark, tmp_path).groupBy("day").count().collect()}
    assert counts == {8: 3, 9: 5}

    # The source corrects the file: the day is replaced, not appended.
    write_raw(tmp_path, DAY, day_rows(DAY, 2))
    pc.run(spark, [DAY], str(tmp_path))
    counts = {r["day"]: r["count"] for r in
              read_curated(spark, tmp_path).groupBy("day").count().collect()}
    assert counts == {8: 3, 9: 2}


def test_rerun_removes_stale_rejected_partition(spark, tmp_path):
    write_raw(tmp_path, DAY, [GOOD, {**GOOD, "CustomerID": None}])
    pc.run(spark, [DAY], str(tmp_path))
    rejected_part = tmp_path / "audit" / "rejected" / "dt=2011-12-09"
    assert rejected_part.is_dir()

    write_raw(tmp_path, DAY, [GOOD])  # no bad rows any more
    pc.run(spark, [DAY], str(tmp_path))
    assert not rejected_part.exists()


def test_missing_raw_file_is_an_input_error(spark, tmp_path):
    code, summary = pc.run(spark, [DAY], str(tmp_path))
    assert code == pc.EXIT_BAD_INPUT
    assert summary["status"] == "MISSING_INPUT"


def test_range_skips_days_without_file(spark, tmp_path):
    first, last = date(2011, 12, 8), date(2011, 12, 10)  # 10th: no file
    write_raw(tmp_path, first, day_rows(first, 2))
    write_raw(tmp_path, DAY, day_rows(DAY, 3))
    code, summary = pc.run(spark, pc.days_between(first, last),
                           str(tmp_path), single_day=False)
    assert code == pc.EXIT_OK
    assert summary["days"] == 2
    assert read_curated(spark, tmp_path).count() == 5


def test_gate_failure_writes_nothing(spark, tmp_path):
    write_raw(tmp_path, DAY, day_rows(DAY, 4))
    pc.run(spark, [DAY], str(tmp_path))

    broken = [{**r, "UnitPrice": "N/A"} for r in day_rows(DAY, 4)]
    write_raw(tmp_path, DAY, broken)
    code, summary = pc.run(spark, [DAY], str(tmp_path))

    assert code == pc.EXIT_DQ_GATE
    assert summary["status"] == "FAILED_DQ_GATE"
    assert read_curated(spark, tmp_path).count() == 4  # old data kept
    metrics = json.loads((tmp_path / "audit" / "dq_metrics"
                          / "dt=2011-12-09" / "clean.json").read_text())
    assert metrics["status"] == "FAILED_DQ_GATE"
    assert metrics["format_errors"] == 4


def test_wrong_header_is_rejected(spark, tmp_path):
    write_raw(tmp_path, DAY, [GOOD], header=HEADER.replace("CustomerID",
                                                           "Customer"))
    with pytest.raises(Exception, match="(?i)header|schema"):
        pc.run(spark, [DAY], str(tmp_path))


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def test_arguments():
    parser = pc.build_arg_parser()
    args = parser.parse_args(["--date", "2011-12-09"])
    assert pc.resolve_days(args, parser) == [DAY]
    args = parser.parse_args(["--start-date", "2011-12-01",
                              "--end-date", "2011-12-09"])
    assert len(pc.resolve_days(args, parser)) == 9
    for bad in (["--date", "2011-13-01"],
                ["--date", "2011-12-09", "--start-date", "2011-12-01"],
                []):
        with pytest.raises(SystemExit):
            parser.parse_args(bad)
    args = parser.parse_args(["--start-date", "2011-12-01"])
    with pytest.raises(SystemExit):
        pc.resolve_days(args, parser)


def test_command_line_exit_code_and_summary(tmp_path):
    """Run the script as Airflow would; the last stdout line is JSON."""
    write_raw(tmp_path, DAY, [GOOD])
    script = str(ROOT / "scripts" / "pyspark_clean.py")
    ok = subprocess.run(
        [sys.executable, script, "--date", "2011-12-09",
         "--data-root", str(tmp_path)],
        capture_output=True, text=True, timeout=300)
    assert ok.returncode == 0, ok.stderr[-2000:]
    summary = json.loads(ok.stdout.strip().splitlines()[-1])
    assert summary["status"] == "SUCCESS"
    assert summary["rows_clean"] == 1

    missing = subprocess.run(
        [sys.executable, script, "--date", "2011-12-10",
         "--data-root", str(tmp_path)],
        capture_output=True, text=True, timeout=300)
    assert missing.returncode == pc.EXIT_BAD_INPUT

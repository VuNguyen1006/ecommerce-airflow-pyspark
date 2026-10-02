"""Tests for scripts/split_raw_by_day.py. Run with: pytest tests/"""

import csv
import json
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import split_raw_by_day as split  # noqa: E402

HEADER = ("InvoiceNo,StockCode,Description,Quantity,InvoiceDate,"
          "UnitPrice,CustomerID,Country")

# Unsorted on purpose (12/1 comes back after 12/2), plus a cancellation,
# a null CustomerID, a non-ASCII description, a quoted comma and a bad date.
ROWS = [
    '536365,85123A,WHITE HANGING HEART,6,12/1/2010 8:26,2.55,17850,'
    'United Kingdom',
    '536366,22633,"HAND WARMER, UNION JACK",6,12/1/2010 8:28,1.85,,'
    'United Kingdom',
    'C536379,D,Discount,-1,12/2/2010 9:41,27.5,14527,United Kingdom',
    '536380,22961,JAM MAKING SET PRINTED \xe9t\xe9,24,12/2/2010 9:41,1.45,'
    '17809,France',
    '536381,22139,RETROSPOT TEA SET,1,12/1/2010 23:59,4.95,15311,'
    'United Kingdom',
    '536382,10002,BAD DATE ROW,12,not-a-date,0.85,16098,United Kingdom',
    '536383,22086,TWO DIGIT MONTH,1,11/30/2011 17:37,2.95,12680,France',
]


def write_input(tmp_path, rows=ROWS, header=HEADER):
    path = tmp_path / "data.csv"
    path.write_bytes(("\r\n".join([header] + rows) + "\r\n")
                     .encode("ISO-8859-1"))
    return path


def read_day(output_dir, day):
    path = output_dir / f"dt={day}" / "transactions.csv"
    with open(path, encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def test_parse_invoice_day():
    assert split.parse_invoice_day("12/1/2010 8:26") == date(2010, 12, 1)
    assert split.parse_invoice_day("12/09/2011 12:50") == date(2011, 12, 9)
    assert split.parse_invoice_day("2011-12-09 12:50:00") == date(2011, 12, 9)
    assert split.parse_invoice_day("13/1/2010 8:26") is None
    assert split.parse_invoice_day("") is None
    assert split.parse_invoice_day(None) is None


def test_splits_rows_into_daily_files(tmp_path):
    out = tmp_path / "raw"
    manifest = split.split_by_day(write_input(tmp_path), out)

    day1 = read_day(out, "2010-12-01")
    assert day1[0] == split.EXPECTED_COLUMNS
    # 3 rows for 12/1, including the one that came after 12/2 rows.
    assert [r[0] for r in day1[1:]] == ["536365", "536366", "536381"]
    assert [r[0] for r in read_day(out, "2010-12-02")[1:]] == [
        "C536379", "536380"]
    assert len(read_day(out, "2011-11-30")) == 2

    assert manifest["rows_read"] == 7
    assert manifest["rows_written"] == 6
    assert manifest["rows_rejected"] == 1
    assert manifest["rows_per_day"] == {
        "2010-12-01": 3, "2010-12-02": 2, "2011-11-30": 1}
    assert json.loads((out / "_manifest.json").read_text()) == manifest


def test_raw_rows_are_copied_unchanged(tmp_path):
    out = tmp_path / "raw"
    split.split_by_day(write_input(tmp_path), out)
    day1 = read_day(out, "2010-12-01")
    # Null CustomerID and the quoted comma survive; nothing is cleaned.
    assert day1[2] == ["536366", "22633", "HAND WARMER, UNION JACK", "6",
                       "12/1/2010 8:28", "1.85", "", "United Kingdom"]
    # Cancellations are kept (cleaning is Spark's job).
    assert read_day(out, "2010-12-02")[1][3] == "-1"
    # ISO-8859-1 input is re-encoded as UTF-8.
    assert read_day(out, "2010-12-02")[2][2].endswith("\xe9t\xe9")


def test_output_uses_lf_line_endings(tmp_path):
    out = tmp_path / "raw"
    split.split_by_day(write_input(tmp_path), out)
    raw = (out / "dt=2010-12-01" / "transactions.csv").read_bytes()
    assert b"\r\n" not in raw


def test_bad_dates_go_to_rejected(tmp_path):
    out = tmp_path / "raw"
    split.split_by_day(write_input(tmp_path), out)
    with open(out / "_rejected" / "transactions.csv", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert [r[0] for r in rows[1:]] == ["536382"]


def test_date_range_filter(tmp_path):
    out = tmp_path / "raw"
    manifest = split.split_by_day(
        write_input(tmp_path), out,
        start_date=date(2010, 12, 2), end_date=date(2010, 12, 31))
    assert manifest["rows_per_day"] == {"2010-12-02": 2}
    assert manifest["rows_out_of_range"] == 4
    assert not (out / "dt=2010-12-01").exists()


def test_rerun_is_idempotent(tmp_path):
    out = tmp_path / "raw"
    src = write_input(tmp_path)
    split.split_by_day(src, out)
    first = (out / "dt=2010-12-01" / "transactions.csv").read_bytes()
    split.split_by_day(src, out)
    second = (out / "dt=2010-12-01" / "transactions.csv").read_bytes()
    assert first == second  # replaced, not appended twice
    assert not (out / ".staging").exists()


def test_rerun_without_bad_rows_removes_old_rejects(tmp_path):
    out = tmp_path / "raw"
    split.split_by_day(write_input(tmp_path), out)
    good_rows = [r for r in ROWS if "not-a-date" not in r]
    split.split_by_day(write_input(tmp_path, rows=good_rows), out)
    assert not (out / "_rejected").exists()


def test_clean_removes_old_partitions(tmp_path):
    out = tmp_path / "raw"
    stale = out / "dt=1999-01-01"
    stale.mkdir(parents=True)
    (stale / "transactions.csv").write_text("old")
    split.split_by_day(write_input(tmp_path), out, clean=True)
    assert not stale.exists()


def test_wrong_header_is_rejected(tmp_path):
    src = write_input(tmp_path, header="order_id,customer_id,price")
    with pytest.raises(ValueError, match="missing columns"):
        split.split_by_day(src, tmp_path / "raw")


def test_clean_with_bad_input_keeps_existing_raw(tmp_path):
    out = tmp_path / "raw"
    split.split_by_day(write_input(tmp_path), out)
    wrong = tmp_path / "wrong.csv"
    wrong.write_text("order_id,customer_id,price\n1,2,3\n")
    with pytest.raises(ValueError):
        split.split_by_day(wrong, out, clean=True)
    assert (out / "dt=2010-12-01" / "transactions.csv").exists()


def test_missing_and_empty_input(tmp_path):
    with pytest.raises(FileNotFoundError):
        split.split_by_day(tmp_path / "nope.csv", tmp_path / "raw")
    empty = tmp_path / "empty.csv"
    empty.write_text("")
    with pytest.raises(ValueError, match="empty"):
        split.split_by_day(empty, tmp_path / "raw")


def test_cli_returns_error_code_for_missing_file(tmp_path):
    code = split.main(["--input", str(tmp_path / "nope.csv"),
                       "--output", str(tmp_path / "raw")])
    assert code == 1


def test_cli_rejects_bad_date_argument():
    with pytest.raises(SystemExit):
        split.main(["--start-date", "2011/12/01"])

"""Tests for nyc_silver_lib.py (plain Python, no Spark).

Run:  pip install pytest && pytest -q test_nyc_silver_lib.py
"""

from datetime import date

import nyc_silver_lib as lib
import pytest


def test_no_personal_column_is_in_the_list_of_kept_permit_columns():
    assert not set(lib.PERMIT_PII) & set(lib.PERMIT_TEXT + lib.PERMIT_DATES + lib.PERMIT_DOUBLES)
    for column in ("owner_s_last_name", "permittee_s_phone", "permittee_s_license", "hic_license"):
        assert column in lib.PERMIT_PII


def test_the_311_json_fields_never_include_an_address():
    assert "unique_key" in lib.J311_FIELDS and "created_date" in lib.J311_FIELDS
    assert not any("address" in f for f in lib.J311_FIELDS)


def test_present_keeps_the_candidate_order_and_skips_missing_columns():
    assert lib.present(["started_at", "starttime", "start_time"], ["starttime", "x", "started_at"]) == [
        "started_at",
        "starttime",
    ]
    assert lib.present(["a"], []) == []


def test_window_predicate_names_the_partition_so_delta_opens_only_those_months():
    one = lib.window_predicate(date(2025, 11, 1), date(2025, 11, 30))
    assert one == "_month = '2025-11' AND _day >= DATE'2025-11-01' AND _day <= DATE'2025-11-30'"
    many = lib.window_predicate(date(2019, 2, 1), date(2025, 10, 31))
    assert many.startswith("_month >= '2019-02' AND _month <= '2025-10' AND ")


def test_month_units_are_the_parallel_batches():
    units = lib.month_units(date(2025, 11, 15), date(2026, 1, 10))
    assert [u[0] for u in units] == ["2025-11", "2025-12", "2026-01"]
    assert units[0][1:] == (date(2025, 11, 15), date(2025, 11, 30))  # the first month is cut at the start day
    assert units[-1][1:] == (date(2026, 1, 1), date(2026, 1, 10))  # and the last one at the end day


def test_permit_batches_per_grain():
    start, end = date(2025, 11, 1), date(2026, 1, 31)
    assert lib.permit_batches(start, end, "window") == [("window", start, end)]
    months = lib.permit_batches(start, end, "month")
    assert [m[0] for m in months] == ["2025-11", "2025-12", "2026-01"]
    assert months[0][1:] == (date(2025, 11, 1), date(2025, 11, 30))
    days = lib.permit_batches(start, end, "day")
    assert len(days) == 92  # 30 + 31 + 31
    assert [d[1] for d in days] == sorted(d[1] for d in days)  # strictly in date order, the merge needs it
    assert all(d[1] == d[2] for d in days)


def test_a_bad_grain_is_rejected():
    with pytest.raises(ValueError):
        lib.permit_batches(date(2025, 1, 1), date(2025, 1, 2), "week")


def test_run_log_row_allows_none_values():
    record = {
        "env": "dev",
        "table": "tlc",
        "month": "2025-11",
        "rows_in": 10,
        "rows_out": None,
        "rows_quarantined": None,
        "rows_duplicates": None,
        "status": "OK",
        "message": "",
        "started_at": "t0",
        "finished_at": "t1",
    }
    row = lib.log_tuple(record)
    assert len(row) == len(lib.LOG_FIELDS) and row[4] is None
    with pytest.raises(ValueError, match="missing"):
        lib.log_tuple({k: v for k, v in record.items() if k != "status"})
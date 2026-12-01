"""Dry-run tests for nyc_silver.py: the unit loop and the log lines, with a fake Spark and fake
bronze tables. Skipped when pyspark is not installed.

Run:  pip install pytest pyspark && pytest -q test_nyc_silver_dry_run.py
"""

import contextlib
import io

import pytest

pytest.importorskip("pyspark")

import nyc_silver as sn


class FakeDf:
    def __init__(self, n):
        self.n = n

    def count(self):
        return self.n


class ExplodingSpark:
    def createDataFrame(self, *a, **k):
        raise AssertionError("a dry run must not write the run log")


def run(monkeypatch, argv, bronze):
    class FakeBuilder:
        def getOrCreate(self):
            return ExplodingSpark()

    class FakeSparkSession:
        builder = FakeBuilder()

    def fake_read(ctx, table, predicate):
        value = bronze(table, predicate) if callable(bronze) else bronze.get(table)
        return None if value is None else FakeDf(value)

    monkeypatch.setattr(sn, "SparkSession", FakeSparkSession)
    monkeypatch.setattr(sn, "read_bronze", fake_read)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        sn.main(["--bucket", "test-bucket", "--dry-run", *argv])
    return out.getvalue()


def test_dry_run_counts_the_bronze_rows_per_source_and_month(monkeypatch):
    bronze = {
        "nyc311_raw": 300,
        "permits_changes_raw": 16161,
        "citibike_trips_raw": 3000,
        "tlc_yellow_raw": 40,
        "tlc_fhvhv_raw": 60,
    }
    text = run(
        monkeypatch,
        ["--env", "dev", "--start", "2025-11-01", "--end", "2025-12-31", "--grain", "month"],
        bronze,
    )
    assert "311 2025-11: OK in=300" in text and "311 2025-12: OK in=300" in text
    assert "permits 2025-11: OK in=16161" in text
    assert "tlc 2025-11: OK in=100" in text  # yellow 40 + fhvhv 60, the other services have no table
    assert "silver finished" in text


def test_permits_grain_window_is_one_unit_and_day_grain_is_one_per_day(monkeypatch):
    bronze = {"permits_changes_raw": 5}
    one = run(
        monkeypatch,
        ["--env", "dev", "--start", "2019-02-01", "--end", "2025-10-31", "--sources", "permits", "--grain", "window"],
        bronze,
    )
    assert one.count("permits ") == 1 and "permits window: OK in=5" in one
    days = run(
        monkeypatch,
        ["--env", "dev", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "permits", "--grain", "day"],
        bronze,
    )
    assert days.count("permits 2025-11-") == 30


def test_stream_mode_reads_the_permits_window_as_one_stream(monkeypatch):
    text = run(
        monkeypatch,
        ["--env", "dev", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "permits",
         "--grain", "day", "--mode", "stream"],
        {"permits_changes_raw": 9},
    )
    assert text.count("permits ") == 1 and "permits window: OK in=9" in text  # grain is ignored in stream mode


def test_every_month_runs_whatever_the_parallelism(monkeypatch):
    for parallel in ("1", "8"):
        text = run(
            monkeypatch,
            ["--env", "dev", "--start", "2024-01-01", "--end", "2024-12-31", "--sources", "311",
             "--parallel", parallel],
            {"nyc311_raw": 7},
        )
        assert text.count("311 2024-") == 12 and text.count("in=7") == 12


def test_a_missing_bronze_table_is_nothing_to_do_not_a_failure(monkeypatch):
    text = run(
        monkeypatch,
        ["--env", "dev", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "311"],
        {},
    )
    assert "311 2025-11: NOTHING_TO_DO" in text


def test_tlc_only_runs_when_the_window_starts_on_the_first(monkeypatch):
    text = run(
        monkeypatch,
        ["--env", "dev", "--start", "2025-11-05", "--end", "2025-11-30", "--sources", "tlc"],
        {"tlc_yellow_raw": 10},
    )
    assert "tlc 2025-11: NOTHING_TO_DO" in text


def test_an_error_in_one_unit_fails_the_run_after_the_others_were_tried(monkeypatch):
    seen = []

    def bronze(table, predicate):
        seen.append(predicate)
        if "2025-11" in predicate and table == "nyc311_raw":
            raise RuntimeError("boom")
        return 7

    with pytest.raises(RuntimeError, match="failed"):
        run(
            monkeypatch,
            ["--env", "dev", "--start", "2025-11-01", "--end", "2025-12-31", "--sources", "311"],
            bronze,
        )
    assert len(seen) == 2  # December was still tried


@pytest.mark.parametrize(
    "argv",
    [
        ["--env", "dev", "--start", "2025-11-05", "--end", "2025-11-01"],
        ["--env", "dev", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "gdelt"],
    ],
)
def test_bad_arguments_are_rejected(monkeypatch, argv):
    with pytest.raises(ValueError):
        run(monkeypatch, argv, {})
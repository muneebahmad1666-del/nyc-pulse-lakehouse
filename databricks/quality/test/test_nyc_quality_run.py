"""Tests for the gate loop in nyc_quality.py with fake tables and a fake engine, plus the native engine on a
small local Spark session. Skipped without pyspark.

Run:  pip install pytest pyspark && pytest -q test_nyc_quality_run.py
"""

import contextlib
import io

import pytest

pytest.importorskip("pyspark")

import nyc_quality as nq
import nyc_quality_lib as lib


class FakeDf:
    def __init__(self, columns, rows):
        self.columns, self.rows = columns, rows

    def count(self):
        return self.rows


TABLES = {
    ("bronze", "permits_changes_raw"): FakeDf(["permit_si_no", "updated_at"], 16161),
    ("bronze", "nyc311_raw"): FakeDf(["raw_json"], 300),
    ("bronze", "citibike_trips_raw"): FakeDf(["started_at", "ended_at"], 1000),
    ("bronze", "citibike_rejected_raw"): FakeDf(["reject_reason"], 0),
    ("bronze", "tlc_yellow_raw"): FakeDf(["tpep_pickup_datetime"], 50),
    ("silver", "nyc311"): FakeDf(["unique_key"], 300),
    ("silver", "permits"): FakeDf(["permit_si_no"], 16161),
}


def run(monkeypatch, argv, manifests=None, failing=(), tables=None):
    tables = TABLES if tables is None else tables
    seen, written, engines = [], [], []

    class FakeBuilder:
        def getOrCreate(self):
            return object()

    class FakeSparkSession:
        builder = FakeBuilder()

    def fake_read(ctx, layer, table, predicate):
        return tables.get((layer, table))

    def fake_checks(ctx, df, rules, label):
        seen.append((label, [r["name"] for r in rules]))
        engines.append(ctx.engine)
        outcomes = [
            {"constraint": r["name"], "status": "Failure" if r["name"] in failing else "Success", "message": ""}
            for r in rules
        ]
        return outcomes, df.rows  # like the native engine: the row count comes with the checks

    monkeypatch.setattr(nq, "SparkSession", FakeSparkSession)
    monkeypatch.setattr(nq, "read_table", fake_read)
    monkeypatch.setattr(nq, "run_checks", fake_checks)
    monkeypatch.setattr(nq, "manifest_rows", lambda ctx, source, month: (manifests or {}).get(source))
    monkeypatch.setattr(nq, "write_results", lambda ctx, results: written.extend(results))
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        nq.main(["--bucket", "b", *argv])
    return out.getvalue(), seen, written, engines


GATE1_NOV = ["--env", "dev", "--gate", "1", "--start", "2025-11-01", "--end", "2025-11-30"]


def test_gate1_checks_the_bronze_tables_and_reconciles_with_the_manifests(monkeypatch):
    text, seen, written, _ = run(monkeypatch, GATE1_NOV, manifests={"permits": 16161, "311": 300})
    labels = [label for label, _ in seen]
    assert "permits_changes_raw 2025-11" in labels and "tlc_yellow_raw 2025-11" in labels
    assert not any("tlc_green_raw" in label for label in labels)  # that table does not exist
    reconciled = {r["source"] for r in written if r["constraint"] == "row_count_matches_manifest"}
    assert reconciled == {"permits", "311"}  # Citi Bike had no manifest in this test
    assert "quality gate 1" in text


def test_a_row_count_that_differs_from_the_manifest_stops_the_pipeline(monkeypatch):
    with pytest.raises(RuntimeError, match="failed"):
        run(monkeypatch, [*GATE1_NOV, "--sources", "permits"], manifests={"permits": 16999})


def test_warn_only_records_the_failure_but_does_not_stop(monkeypatch):
    _, _, written, _ = run(monkeypatch, [*GATE1_NOV, "--sources", "permits", "--warn-only"], manifests={"permits": 16999})
    assert any(r["status"] == "Failure" for r in written)


def test_gate2_checks_the_silver_months_and_the_whole_permits_table_once(monkeypatch):
    _, seen, _, _ = run(
        monkeypatch,
        ["--env", "dev", "--gate", "2", "--start", "2025-11-01", "--end", "2025-12-31", "--sources", "311,permits"],
    )
    labels = [label for label, _ in seen]
    assert labels.count("nyc311 2025-11") == 1 and labels.count("nyc311 2025-12") == 1
    assert labels.count("permits all") == 1  # not once per month


def test_months_checked_in_parallel_give_the_same_results_as_one_at_a_time(monkeypatch):
    argv = ["--env", "dev", "--gate", "2", "--start", "2024-01-01", "--end", "2024-12-31", "--sources", "311"]
    tables = {("silver", "nyc311"): FakeDf(["unique_key"], 5)}
    _, seen1, written1, _ = run(monkeypatch, [*argv, "--parallel", "1"], tables=tables)
    _, seen8, written8, _ = run(monkeypatch, [*argv, "--parallel", "8"], tables=tables)
    assert len(seen1) == len(seen8) == 12
    assert [r["month"] for r in written1] == [r["month"] for r in written8]  # the order is kept


def test_the_engine_option_reaches_the_checks(monkeypatch):
    *_, engines = run(monkeypatch, [*GATE1_NOV, "--sources", "311", "--engine", "deequ"])
    assert set(engines) == {"deequ"}
    *_, engines = run(monkeypatch, [*GATE1_NOV, "--sources", "311"])
    assert set(engines) == {"native"}  # the default


def test_a_failed_constraint_stops_the_pipeline(monkeypatch):
    with pytest.raises(RuntimeError, match="quality check"):
        run(
            monkeypatch,
            ["--env", "dev", "--gate", "2", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "311"],
            failing=("complete_unique_key",),
        )


def test_a_missing_table_is_a_failure_not_a_silent_pass(monkeypatch):
    with pytest.raises(RuntimeError):
        run(
            monkeypatch,
            ["--env", "dev", "--gate", "2", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "311"],
            tables={},
        )


@pytest.mark.parametrize(
    "argv",
    [
        ["--env", "dev", "--gate", "1", "--start", "2025-11-05", "--end", "2025-11-01"],
        ["--env", "dev", "--gate", "1", "--start", "2025-11-01", "--end", "2025-11-30", "--sources", "gdelt"],
    ],
)
def test_bad_arguments_are_rejected(monkeypatch, argv):
    with pytest.raises(ValueError):
        run(monkeypatch, argv)


# ---- the native engine on real Spark data


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[1]").appName("quality-tests")
            .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").getOrCreate()
        )
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"local Spark cannot start: {e}")
    yield session
    session.stop()


def test_native_engine_checks_a_whole_table_in_one_pass_and_finds_the_problems(spark):
    df = spark.createDataFrame(
        [("1", "Brooklyn", 5), ("2", "Queens", 7), ("2", "Narnia", -3), (None, "Bronx", 1)],
        "unique_key string, borough string, duration_seconds int",
    )
    rules = [
        lib.spec("size", minimum=1),
        lib.spec("complete", "unique_key"),
        lib.spec("unique", "unique_key"),
        lib.spec("non_negative", "duration_seconds"),
        lib.spec("satisfies", expr=f"borough IN ({lib.BOROUGHS})", name="borough_standard"),
    ]
    results, rows = nq.run_checks_native(df, rules)
    got = {r["constraint"]: r["status"] for r in results}
    assert rows == 4
    assert got == {
        "size": "Success",
        "complete_unique_key": "Failure",  # one missing key
        "unique_unique_key": "Failure",  # key 2 twice
        "non_negative_duration_seconds": "Failure",  # -3
        "borough_standard": "Failure",  # Narnia
    }
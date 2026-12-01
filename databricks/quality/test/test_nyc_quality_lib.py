"""Tests for nyc_quality_lib.py (plain Python, no Spark, no PyDeequ).

Run:  pip install pytest && pytest -q test_nyc_quality_lib.py
"""

from datetime import date

import nyc_quality_lib as lib
import pytest


def all_gate2_rules():
    for table, cfg in lib.GATE2.items():
        for rule in cfg["rules"]:
            yield table, rule


def test_every_gate2_rule_only_names_columns_that_exist_in_the_silver_table():
    for table, rule in all_gate2_rules():
        for column in rule["columns"]:
            assert column in lib.SILVER_COLUMNS[table], f"{table}: {rule['name']} names unknown column {column}"


def test_every_rule_is_well_formed():
    rules = [r for _, r in all_gate2_rules()] + [r for rs in lib.GATE1.values() for r in rs]
    for rule in rules:
        assert rule["kind"] in lib.KINDS
        assert 0 < rule["threshold"] <= 1
        if rule["kind"] == "satisfies":
            assert rule["expr"] and rule["name"]
        if rule["kind"] in {"complete", "completeness", "unique", "non_negative"}:
            assert rule["column"]


def test_the_keys_are_checked_for_uniqueness_in_silver_but_tlc_has_no_key_rule():
    unique = {(t, r["column"]) for t, r in all_gate2_rules() if r["kind"] == "unique"}
    assert ("permits", "permit_si_no") in unique  # the MERGE must leave one row per permit
    assert ("nyc311", "unique_key") in unique and ("citibike_trips", "trip_key") in unique
    assert not any(t == "tlc_trips" for t, _ in unique)  # TLC rows have no key


def test_a_bad_rule_kind_is_rejected():
    with pytest.raises(ValueError):
        lib.spec("magic", "x")


def test_start_time_rule_uses_whichever_old_or_new_column_exists():
    rule = next(r for r in lib.GATE1["citibike_trips_raw"] if r["name"] == "has_start_time")
    new_only = lib.resolve(rule, ["started_at", "ended_at"])
    assert new_only["expr"] == "coalesce(`started_at`) IS NOT NULL"
    both = lib.resolve(rule, ["starttime", "started_at"])
    assert both["expr"] == "coalesce(`started_at`, `starttime`) IS NOT NULL"
    assert lib.resolve(rule, ["something_else"]) is None  # no start column at all: the rule is skipped


def test_a_rule_is_skipped_when_its_column_is_missing_but_size_always_applies():
    complete = lib.spec("complete", "ride_id")
    assert lib.resolve(complete, ["a", "b"]) is None
    assert lib.resolve(complete, ["ride_id"]) is complete
    assert lib.resolve(lib.spec("size"), []) is not None


def test_rows_match_the_manifest_within_the_tolerance():
    assert lib.count_matches(16161, 16161) is True
    assert lib.count_matches(16160, 16161) is False  # permits and 311 must match exactly
    assert lib.count_matches(3_416_092, 3_420_000, tolerance=0.005) is True  # Citi Bike: a few stray rows
    assert lib.count_matches(3_000_000, 3_420_000, tolerance=0.005) is False
    assert lib.count_matches(5, None) is None  # no manifest: nothing to compare
    assert lib.count_matches(0, 0) is True


def test_result_rows_have_a_fixed_shape_and_failures_are_found():
    record = {
        "env": "dev", "gate": "1", "source": "311", "table": "nyc311_raw", "month": "2025-11",
        "constraint": "SizeConstraint", "status": "Failure", "message": "", "run_at": None,
    }
    assert len(lib.result_tuple(record)) == len(lib.RESULT_FIELDS)
    assert lib.failures([record, {**record, "status": "Success"}]) == [record]
    with pytest.raises(ValueError, match="missing"):
        lib.result_tuple({k: v for k, v in record.items() if k != "status"})


def test_predicates_name_the_partition_column():
    assert lib.window_predicate(date(2025, 11, 1), date(2025, 11, 30)).startswith("_month = '2025-11' AND ")
    assert lib.month_predicate("2025-11") == "_month = '2025-11'"
    assert len(lib.months_in_window(date(2019, 2, 1), date(2026, 10, 31))) == 93


# ---- the native engine: the numbers and the verdicts, without Spark


def test_one_aggregation_carries_every_metric_of_a_table():
    rules = lib.GATE2["nyc311"]["rules"]
    exprs = lib.metric_exprs(rules)
    aliases = [a for a, _ in exprs]
    assert aliases[0] == "n" and len(aliases) == len(set(aliases))  # no clash between metrics
    assert any("count(DISTINCT `unique_key`)" in e for _, e in exprs)  # the uniqueness rule


def test_evaluate_gives_success_and_failure_with_a_reason():
    rules = [
        lib.spec("size", minimum=10),
        lib.spec("complete", "a"),
        lib.spec("completeness", "b", threshold=0.9),
        lib.spec("unique", "k"),
        lib.spec("satisfies", expr="x > 0", name="x_positive", threshold=0.5),
        lib.spec("non_negative", "d"),
    ]
    values = {"n": 10, "m1": 10, "m2": 8, "m3": 10, "d3": 9, "m4": 5, "m5": 10}
    got = {r["constraint"]: r for r in lib.evaluate(rules, values)}
    assert got["size"]["status"] == "Success"
    assert got["complete_a"]["status"] == "Success"
    assert got["completeness_b"]["status"] == "Failure" and "0.80000" in got["completeness_b"]["message"]
    assert got["unique_k"]["status"] == "Failure" and "1 duplicated" in got["unique_k"]["message"]
    assert got["x_positive"]["status"] == "Success"  # 0.5 of the rows is exactly the threshold
    assert got["non_negative_d"]["status"] == "Success"
    assert lib.evaluate([lib.spec("size", minimum=1)], {"n": 0})[0]["status"] == "Failure"  # an empty table fails
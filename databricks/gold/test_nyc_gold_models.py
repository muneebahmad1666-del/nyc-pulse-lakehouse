"""Tests for the gold dbt project (nyc_gold/) on a small local Spark session. No Databricks or dbt needed.

Every model and singular test is rendered with Jinja (ref, source, var, config and is_incremental are faked), built
in dependency order against tiny fake silver tables, and checked. The dbt YAML tests (keys, foreign keys, grain,
ranges) are re-run here as plain SQL, so a broken join shows up before a real warehouse run.

Run:  pip install pytest pyspark jinja2 pyyaml && pytest -q test_nyc_gold_models.py
"""

import os
import re
import shutil
import subprocess
import tempfile
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")
jinja2 = pytest.importorskip("jinja2")
yaml = pytest.importorskip("yaml")

PROJECT = Path(__file__).parent / "nyc_gold"
BUILD_ORDER = [
    "dim_date", "dim_borough", "dim_service", "dim_zone", "dim_station", "dim_complaint_type",
    "dim_permit_type", "fact_tlc_trips_daily", "fact_citibike_trips_daily", "fact_311_requests_daily",
    "fact_permits", "mart_borough_daily_activity", "mart_311_resolution_by_borough_month",
    "mart_permit_pipeline_month", "mart_citibike_station_month", "mart_city_monthly_summary",
]
SEEDS = {"taxi_zone_lookup"}
DEFAULT_VARS = {
    "date_start": "1980-01-01", "date_end": "2035-12-31", "from_month": "2019-01", "reconcile_from_month": "2025-01",
}


# ------------------------------------------------------------------------------ a tiny stand-in for dbt's Jinja


class Renderer:
    def __init__(self, variables=None, incremental=False):
        self.vars = {**DEFAULT_VARS, **(variables or {})}
        self.incremental = incremental
        self.configs = {}
        self.env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        self.macros = "\n".join(p.read_text() for p in sorted((PROJECT / "macros").glob("*.sql")))

    def render(self, path):
        configs = self.configs.setdefault(Path(path).stem, {})

        def config(**kw):
            configs.update(kw)
            return ""

        def var(name, default=None):
            if name in self.vars:
                return self.vars[name]
            if default is None:
                raise KeyError(f"var {name} is not defined")
            return default

        template = self.env.from_string(self.macros + "\n" + Path(path).read_text())
        return template.render(
            ref=lambda name: f"gold_t.{name}",
            source=lambda src, table: f"{src}_t.{table}",
            config=config,
            var=var,
            is_incremental=lambda: self.incremental,
            target=SimpleNamespace(database="spark_catalog"),
        )


def model_path(name):
    return next(PROJECT.glob(f"models/**/{name}.sql"))


# ------------------------------------------------------------------------------ Spark and fake silver data


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="gold-wh-")
    try:
        session = (
            SparkSession.builder.master("local[1]").appName("gold-tests")
            .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", warehouse).getOrCreate()
        )
    except Exception as e:  # noqa: BLE001 - no Java or no Spark here: skip, do not fail
        pytest.skip(f"local Spark cannot start: {e}")
    for db in ("silver_t", "gold_t"):
        session.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
        session.sql(f"CREATE DATABASE {db}")
    yield session
    session.stop()
    shutil.rmtree(warehouse, ignore_errors=True)


def ts(text):
    return datetime.fromisoformat(text)


def load_silver(spark):
    d = date.fromisoformat
    spark.createDataFrame(
        [
            # yellow: two trips on 11-03 from zone 132 (one without a dropoff), one from zone 7 on 11-04
            ("yellow", ts("2025-11-03 10:00:00"), ts("2025-11-03 10:20:00"), 132, 236, d("2025-11-03"), "2025-11"),
            ("yellow", ts("2025-11-03 11:00:00"), None, 132, 7, d("2025-11-03"), "2025-11"),
            ("yellow", ts("2025-11-04 09:00:00"), ts("2025-11-04 09:30:00"), 7, 132, d("2025-11-04"), "2025-11"),
            ("fhvhv", ts("2025-11-03 12:00:00"), ts("2025-11-03 12:10:00"), None, 5, d("2025-11-03"), "2025-11"),
            ("fhvhv", ts("2025-12-01 12:00:00"), ts("2025-12-01 12:40:00"), 132, 5, d("2025-12-01"), "2025-12"),
            ("green", ts("2025-12-02 08:00:00"), ts("2025-12-02 08:05:00"), 7, 7, None, "2025-12"),  # no trip_date
        ],
        "service string, pickup_ts timestamp, dropoff_ts timestamp, pu_location_id int, do_location_id int, "
        "trip_date date, _month string",
    ).write.saveAsTable("silver_t.tlc_trips")

    spark.createDataFrame(
        [
            ("S1", "Main St", 40.70, -73.90, "S2", "Second Ave", 40.71, -73.91, ts("2025-11-03 08:00:00"),
             ts("2025-11-03 08:10:00"), 600, "member", "electric_bike", "2025-11", d("2025-11-03")),
            ("S1", "Main St", 40.70, -73.90, "S2", "Second Ave", 40.71, -73.91, ts("2025-11-03 09:00:00"),
             ts("2025-11-03 09:05:00"), 300, "member", "electric_bike", "2025-11", d("2025-11-03")),
            ("S2", "Second Ave", 40.71, -73.91, "S1", "Main St", 40.70, -73.90, ts("2025-11-03 10:00:00"),
             ts("2025-11-03 10:20:00"), 1200, "casual", "classic_bike", "2025-11", d("2025-11-03")),
            (None, None, None, None, "S1", "Main St", 40.70, -73.90, ts("2025-12-01 10:00:00"),
             ts("2025-12-01 10:01:00"), 60, None, None, "2025-12", d("2025-12-01")),
        ],
        "start_station_id string, start_station_name string, start_lat double, start_lng double, "
        "end_station_id string, end_station_name string, end_lat double, end_lng double, started_at timestamp, "
        "ended_at timestamp, duration_seconds long, rider_type string, bike_type string, _month string, _day date",
    ).write.saveAsTable("silver_t.citibike_trips")

    spark.createDataFrame(
        [
            ("1", ts("2025-11-03 10:00:00"), ts("2025-11-04 10:00:00"), "NYPD", "Police Department", "Noise", "Brooklyn"),
            ("2", ts("2025-11-03 11:00:00"), None, "NYPD", "Police Department", "Noise", "Brooklyn"),
            ("3", ts("2025-11-03 12:00:00"), ts("2025-11-03 14:00:00"), "DOT", "Transportation", "Pothole", "Queens"),
            ("4", ts("2025-11-03 13:00:00"), None, None, None, None, None),  # nothing known about it
        ],
        "unique_key string, created_date timestamp, closed_date timestamp, agency string, agency_name string, "
        "complaint_type string, borough string",
    ).write.saveAsTable("silver_t.nyc311")

    spark.createDataFrame(
        [
            ("P1", "NB", "Residential", "Foundation", "Plumbing", "Brooklyn", "ISSUED", d("2025-10-01"),
             d("2025-11-03"), d("2026-11-03"), False, 40.6, -73.9),
            ("P2", "NB", "Residential", "Foundation", "Plumbing", "Queens", "ISSUED", d("2025-11-01"),
             d("2025-11-03"), None, False, None, None),
            ("P3", None, None, None, None, None, "REVOKED", None, None, None, True, None, None),  # deleted, nothing known
            ("P4", "NB", "Residential", "Foundation", "Plumbing", "Manhattan", "ISSUED", d("1999-05-01"),
             d("2004-01-26"), d("2999-01-01"), False, None, None),  # an old permit; its expiration is outside the calendar
            ("P5", None, None, None, None, None, "ISSUED", d("1850-03-01"), d("2999-01-01"), None, False, None, None),  # all dates bogus
        ],
        "permit_si_no string, job_type string, permit_type string, permit_subtype string, work_type string, "
        "borough string, permit_status string, filing_date date, issuance_date date, expiration_date date, "
        "is_deleted boolean, latitude double, longitude double",
    ).write.saveAsTable("silver_t.permits")


def seed_zone_lookup(spark, rows):
    spark.createDataFrame(rows, "LocationID int, Borough string, Zone string, service_zone string").write.mode(
        "overwrite"
    ).saveAsTable("gold_t.taxi_zone_lookup")


def build(spark, renderer, names=BUILD_ORDER):
    for name in names:
        spark.sql(renderer.render(model_path(name))).write.mode("overwrite").saveAsTable(f"gold_t.{name}")


@pytest.fixture(scope="module")
def built(spark):
    load_silver(spark)
    seed_zone_lookup(spark, [(132, "Queens", "JFK Airport", "Airports"), (7, "Queens", "Astoria", "Boro Zone"),
                             (236, "Manhattan", "Upper East Side", "Yellow Zone")])
    renderer = Renderer()
    build(spark, renderer)
    return renderer


def rows(spark, sql):
    return [r.asDict() for r in spark.sql(sql).collect()]


# ------------------------------------------------------------------------------ dimensions


def test_dim_date_has_a_row_per_day_and_the_unknown_member(spark, built):
    r = {x["date_key"]: x for x in rows(spark, "select * from gold_t.dim_date where date_key in (-1, 20251103, 20251109)")}
    assert r[20251103]["day_name"] == "Monday" and r[20251103]["is_weekend"] is False
    assert r[20251103]["year_month"] == "2025-11" and r[20251103]["calendar_quarter"] == 4
    assert r[20251109]["day_name"] == "Sunday" and r[20251109]["is_weekend"] is True
    assert r[-1]["month_name"] == "Unknown" and r[-1]["full_date"] is None
    assert spark.table("gold_t.dim_date").count() == (date(2035, 12, 31) - date(1980, 1, 1)).days + 1 + 1


def test_dim_borough_and_service_are_the_conformed_small_dimensions(spark, built):
    assert {x["borough_name"] for x in rows(spark, "select * from gold_t.dim_borough")} == {
        "Unknown", "Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island"}
    assert {x["service_name"] for x in rows(spark, "select * from gold_t.dim_service")} == {
        "unknown", "yellow", "green", "fhv", "fhvhv"}


def test_dim_zone_has_every_seen_zone_with_its_borough_from_the_seed(spark, built):
    z = {x["zone_key"]: x for x in rows(spark, "select * from gold_t.dim_zone")}
    assert set(z) == {-1, 5, 7, 132, 236}  # 5 is only seen in the data, not in the seed
    assert z[132]["zone_name"] == "JFK Airport" and z[132]["borough_key"] == 4  # Queens
    assert z[236]["borough_key"] == 3  # Manhattan
    assert z[5]["zone_name"] == "Unknown" and z[5]["borough_key"] == -1  # not in the seed: still a valid row


def test_dim_station_covers_both_ends_and_uses_the_median_position(spark, built):
    s = {x["station_key"]: x for x in rows(spark, "select * from gold_t.dim_station")}
    assert set(s) == {"S1", "S2", "-1"}
    assert s["S1"]["station_name"] == "Main St" and s["S1"]["latitude"] == pytest.approx(40.70)


def test_dim_complaint_and_permit_type_have_one_row_per_combination(spark, built):
    c = rows(spark, "select * from gold_t.dim_complaint_type")
    assert sorted((x["agency"], x["complaint_type"]) for x in c) == [
        ("DOT", "Pothole"), ("NYPD", "Noise"), ("Unknown", "Unknown")]
    assert [x["complaint_key"] for x in c].count("-1") == 1  # the all-missing request is the Unknown member, once
    p = rows(spark, "select * from gold_t.dim_permit_type")
    assert sorted(x["permit_type"] for x in p) == ["Residential", "Unknown"]
    assert [x["permit_type_key"] for x in p].count("-1") == 1


# ------------------------------------------------------------------------------ facts


def test_fact_tlc_counts_trips_durations_and_keeps_unknown_zones(spark, built):
    f = {(x["date_key"], x["service_key"], x["pickup_zone_key"]): x for x in rows(spark, "select * from gold_t.fact_tlc_trips_daily")}
    a = f[(20251103, 1, 132)]  # two yellow trips from zone 132 on 11-03
    assert (a["trips"], a["trips_with_duration"], a["year_month"]) == (2, 1, "2025-11")
    assert a["total_duration_minutes"] == pytest.approx(20.0)
    assert f[(20251104, 1, 7)]["total_duration_minutes"] == pytest.approx(30.0)
    assert f[(20251103, 4, -1)]["trips"] == 1  # the trip without a pickup zone is kept under the Unknown zone
    assert sum(x["trips"] for x in f.values()) == 5  # the trip without a trip_date is not counted


def test_fact_citibike_groups_by_day_station_rider_and_bike(spark, built):
    f = {(x["date_key"], x["start_station_key"], x["rider_type"], x["bike_type"]): x
         for x in rows(spark, "select * from gold_t.fact_citibike_trips_daily")}
    a = f[(20251103, "S1", "member", "electric_bike")]
    assert (a["trips"], a["total_duration_seconds"]) == (2, 900)
    assert f[(20251103, "S2", "casual", "classic_bike")]["trips"] == 1
    assert f[(20251201, "-1", "unknown", "unknown")]["trips"] == 1  # no station, rider or bike type: Unknown members


def test_fact_311_counts_requests_closures_and_resolution_time(spark, built):
    f = {(x["date_key"], x["borough_key"]): x for x in rows(spark, "select * from gold_t.fact_311_requests_daily")}
    noise = f[(20251103, 2)]  # Brooklyn
    assert (noise["requests"], noise["closed_requests"]) == (2, 1)
    assert noise["total_resolution_hours"] == pytest.approx(24.0)
    pothole = f[(20251103, 4)]  # Queens
    assert pothole["total_resolution_hours"] == pytest.approx(2.0)
    assert f[(20251103, -1)]["complaint_key"] == "-1"  # nothing known: Unknown borough and Unknown complaint


def test_fact_permits_has_one_row_per_permit_with_role_playing_dates(spark, built):
    f = {x["permit_si_no"]: x for x in rows(spark, "select * from gold_t.fact_permits")}
    assert set(f) == {"P1", "P2", "P3", "P4", "P5"}
    assert (f["P1"]["filing_date_key"], f["P1"]["issuance_date_key"], f["P1"]["expiration_date_key"]) == (
        20251001, 20251103, 20261103)
    assert f["P1"]["days_to_issue"] == 33 and f["P1"]["borough_key"] == 2
    assert f["P2"]["expiration_date_key"] == -1  # a missing date points at the Unknown date
    assert f["P3"]["is_deleted"] is True and f["P3"]["permit_type_key"] == "-1" and f["P3"]["borough_key"] == -1
    # an old permit keeps its real dates; a date outside the calendar becomes the Unknown date, never an orphan key
    assert (f["P4"]["filing_date_key"], f["P4"]["issuance_date_key"], f["P4"]["expiration_date_key"]) == (19990501, 20040126, -1)
    assert f["P4"]["days_to_issue"] == (date(2004, 1, 26) - date(1999, 5, 1)).days
    assert (f["P5"]["filing_date_key"], f["P5"]["issuance_date_key"]) == (-1, -1) and f["P5"]["days_to_issue"] is None


# ------------------------------------------------------------------------------ the drill-across mart


def test_the_mart_puts_three_facts_side_by_side_through_the_conformed_dimensions(spark, built):
    m = {(x["date_key"], x["borough_key"]): x for x in rows(spark, "select * from gold_t.mart_borough_daily_activity")}
    queens = m[(20251103, 4)]  # Queens on 2025-11-03: one 311 request, one permit issued, two taxi pickups (both from zone 132)
    assert queens["requests_311"] == 1 and queens["permits_issued"] == 1 and queens["taxi_trips"] == 2
    brooklyn = m[(20251103, 2)]
    assert (brooklyn["requests_311"], brooklyn["permits_issued"], brooklyn["taxi_trips"]) == (2, 1, 0)
    assert m[(20251103, -1)]["taxi_trips"] == 1  # the fhvhv trip without a zone lands in the Unknown borough
    assert (20251103, 3) not in m  # nothing happened in Manhattan that day


# ------------------------------------------------------------------------------ the dbt tests themselves


def gold_yaml():
    out = []
    for f in sorted((PROJECT / "models").rglob("*.yml")):
        out.append(yaml.safe_load(f.read_text()))
    return out


def declared_models():
    return {m["name"]: m for doc in gold_yaml() for m in doc.get("models", [])}


def test_every_model_has_a_sql_file_a_yaml_entry_and_real_columns(spark, built):
    declared = declared_models()
    assert set(declared) == set(BUILD_ORDER)
    for name, model in declared.items():
        have = {c.lower() for c in spark.table(f"gold_t.{name}").columns}
        for column in model.get("columns", []):
            assert column["name"].lower() in have, f"{name}.{column['name']} is not a column of the model"


def args_of(body):
    """The arguments of a generic test (dbt 1.10.5+ nests them under `arguments`)."""
    return body["arguments"]


def test_every_column_of_every_model_is_documented(spark, built):
    """The dbt docs site is only useful if nothing is blank: each built column needs a description in the YAML."""
    for name, model in declared_models().items():
        assert model.get("description"), f"{name} has no description"
        described = {c["name"].lower() for c in model.get("columns", []) if c.get("description")}
        for column in spark.table(f"gold_t.{name}").columns:
            assert column.lower() in described, f"{name}.{column} has no description"


def test_the_doc_blocks_used_in_the_yaml_exist():
    blocks = set(re.findall(r"{% docs (\w+) %}", (PROJECT / "models" / "docs.md").read_text()))
    used = set()
    for path in (PROJECT / "models").rglob("*.yml"):
        used |= set(re.findall(r"doc\('(\w+)'\)", path.read_text()))
    assert used and used <= blocks, f"missing doc blocks: {used - blocks}"
    assert "__overview__" in blocks


def column_tests(model):
    for column in model.get("columns", []):
        for t in column.get("data_tests", []):
            yield column["name"], t


def test_the_yaml_foreign_keys_have_no_orphans(spark, built):
    checked = 0
    for name, model in declared_models().items():
        for column, t in column_tests(model):
            if isinstance(t, dict) and "relationships" in t:
                target = re.search(r"ref\('(\w+)'\)", args_of(t["relationships"])["to"]).group(1)
                field = args_of(t["relationships"])["field"]
                orphans = spark.sql(
                    f"select f.{column} from gold_t.{name} f left join gold_t.{target} d on d.{field} = f.{column} "
                    f"where f.{column} is not null and d.{field} is null").count()
                assert orphans == 0, f"{name}.{column} has {orphans} keys missing from {target}.{field}"
                checked += 1
    assert checked >= 12  # the constellation really is wired through the conformed dimensions


def test_the_yaml_grain_keys_and_ranges_hold(spark, built):
    for name, model in declared_models().items():
        for t in model.get("data_tests", []):
            if "dbt_utils.unique_combination_of_columns" in t:
                cols = ", ".join(args_of(t["dbt_utils.unique_combination_of_columns"])["combination_of_columns"])
                dup = spark.sql(f"select {cols}, count(*) c from gold_t.{name} group by {cols} having count(*) > 1").count()
                assert dup == 0, f"{name}: grain ({cols}) is not unique"
            if "dbt_utils.expression_is_true" in t:
                expr = args_of(t["dbt_utils.expression_is_true"])["expression"]
                assert spark.sql(f"select * from gold_t.{name} where not ({expr})").count() == 0, f"{name}: {expr}"
        for column, t in column_tests(model):
            if t in ("unique", "not_null"):
                bad = (f"select {column} from gold_t.{name} group by {column} having count(*) > 1" if t == "unique"
                       else f"select * from gold_t.{name} where {column} is null")
                assert spark.sql(bad).count() == 0, f"{name}.{column} fails {t}"
            if isinstance(t, dict) and "dbt_utils.accepted_range" in t:
                body = t["dbt_utils.accepted_range"]
                r = args_of(body)
                if body.get("config", {}).get("severity") == "warn":
                    continue
                if "min_value" in r:
                    assert spark.sql(f"select * from gold_t.{name} where {column} < {r['min_value']}").count() == 0, f"{name}.{column}"
                if "max_value" in r:
                    assert spark.sql(f"select * from gold_t.{name} where {column} > {r['max_value']}").count() == 0, f"{name}.{column}"
            if isinstance(t, dict) and "accepted_values" in t:
                values = ", ".join(f"'{v}'" for v in args_of(t["accepted_values"])["values"])
                assert spark.sql(f"select * from gold_t.{name} where {column} not in ({values})").count() == 0, f"{name}.{column}"


def test_the_singular_reconciliation_tests_pass_on_good_data(spark, built):
    tests = sorted((PROJECT / "tests").glob("*.sql"))
    assert len(tests) == 7
    for path in tests:
        failing = spark.sql(built.render(path)).collect()
        if path.name == "assert_permit_dates_inside_calendar.sql":
            # this one only warns, and our test data has one permit with dates outside the calendar (P4: expiration, P5: all)
            assert "severity='warn'" in path.read_text()
            assert [r.asDict() for r in failing] == [{"permits_with_a_date_outside_the_calendar": 2}]
            continue
        assert failing == [], f"{path.name} returned {failing}"


def test_the_reconciliation_tests_catch_a_fact_that_lost_rows(spark, built):
    spark.table("gold_t.fact_311_requests_daily").write.mode("overwrite").saveAsTable("gold_t.fact_311_bak")
    try:  # a broken fact: one row is missing
        spark.table("gold_t.fact_311_bak").where("not (date_key = 20251103 and borough_key = 4)").write.mode(
            "overwrite").saveAsTable("gold_t.fact_311_requests_daily")
        failing = spark.sql(built.render(PROJECT / "tests" / "assert_311_fact_matches_silver.sql")).collect()
        assert len(failing) == 1 and failing[0]["requests_silver"] == failing[0]["requests_gold"] + 1
    finally:
        spark.table("gold_t.fact_311_bak").write.mode("overwrite").saveAsTable("gold_t.fact_311_requests_daily")
        spark.sql("drop table if exists gold_t.fact_311_bak")


# ------------------------------------------------------------------------------ incremental facts


def test_the_big_facts_are_incremental_by_month_with_replace_where(built):
    for name in ("fact_tlc_trips_daily", "fact_citibike_trips_daily"):
        r = Renderer(variables={"from_month": "2025-12"})
        r.render(model_path(name))
        cfg = r.configs[name]
        assert cfg["materialized"] == "incremental" and cfg["incremental_strategy"] == "replace_where"
        assert cfg["partition_by"] == ["year_month"]
        assert cfg["incremental_predicates"] == ["year_month >= '2025-12'"]


def test_an_incremental_run_only_reads_the_months_from_from_month(spark, built):
    for name, total in (("fact_tlc_trips_daily", 1), ("fact_citibike_trips_daily", 1)):  # the dateless trip is out
        sql = Renderer(variables={"from_month": "2025-12"}, incremental=True).render(model_path(name))
        assert "_month >= '2025-12'" in sql
        got = spark.sql(sql)
        assert {r["year_month"] for r in got.collect()} == {"2025-12"}
        assert got.agg({"trips": "sum"}).collect()[0][0] == total
    # a full refresh (or the first run) has no month filter
    assert "_month >=" not in Renderer().render(model_path("fact_tlc_trips_daily"))


def test_the_dimensions_and_small_facts_are_plain_tables(built):
    for name in BUILD_ORDER:
        if name not in ("fact_tlc_trips_daily", "fact_citibike_trips_daily"):
            r = Renderer()
            r.render(model_path(name))
            assert r.configs[name].get("materialized", "table") == "table"


def test_no_fact_key_can_point_outside_the_calendar(spark, built):
    """The bug of the first prod run: permit dates before or after dim_date made the date keys orphans."""
    for table, columns in (("fact_permits", ["filing_date_key", "issuance_date_key", "expiration_date_key"]),
                           ("fact_311_requests_daily", ["date_key"]), ("fact_tlc_trips_daily", ["date_key"]),
                           ("fact_citibike_trips_daily", ["date_key"]), ("mart_borough_daily_activity", ["date_key"])):
        for column in columns:
            orphans = spark.sql(f"select count(*) c from gold_t.{table} f left join gold_t.dim_date d on d.date_key = f.{column} "
                                f"where d.date_key is null").collect()[0]["c"]
            assert orphans == 0, f"{table}.{column} has {orphans} keys outside dim_date"


# ------------------------------------------------------------------------------ the four monthly marts


def test_311_resolution_mart_by_month_and_borough(spark, built):
    m = {(x["year_month"], x["borough_name"]): x for x in rows(spark, "select * from gold_t.mart_311_resolution_by_borough_month")}
    assert set(m) == {("2025-11", "Brooklyn"), ("2025-11", "Queens"), ("2025-11", "Unknown")}
    b = m[("2025-11", "Brooklyn")]
    assert (b["requests"], b["closed_requests"], b["closed_rate"]) == (2, 1, 0.5)
    assert b["total_resolution_hours"] == pytest.approx(24.0) and b["avg_resolution_hours"] == pytest.approx(24.0)
    assert m[("2025-11", "Queens")]["avg_resolution_hours"] == pytest.approx(2.0)
    unknown = m[("2025-11", "Unknown")]
    assert unknown["closed_requests"] == 0 and unknown["avg_resolution_hours"] is None  # nothing closed: no average


def test_permit_pipeline_mart_counts_filed_issued_and_days_to_issue(spark, built):
    m = {(x["year_month"], x["borough_name"]): x for x in rows(spark, "select * from gold_t.mart_permit_pipeline_month")}
    assert set(m) == {("2025-10", "Brooklyn"), ("2025-11", "Queens"), ("2025-11", "Brooklyn"),
                      ("1999-05", "Manhattan"), ("2004-01", "Manhattan")}  # P5 (bogus dates) is in no month
    assert (m[("1999-05", "Manhattan")]["permits_filed"], m[("2004-01", "Manhattan")]["permits_issued"]) == (1, 1)
    oct_ = m[("2025-10", "Brooklyn")]  # P1 was filed in October, issued in November
    assert (oct_["permits_filed"], oct_["permits_issued"], oct_["avg_days_to_issue"]) == (1, 0, None)
    assert (m[("2025-11", "Brooklyn")]["permits_filed"], m[("2025-11", "Brooklyn")]["permits_issued"]) == (0, 1)
    assert m[("2025-11", "Brooklyn")]["avg_days_to_issue"] == pytest.approx(33.0)
    assert m[("2025-11", "Queens")]["avg_days_to_issue"] == pytest.approx(2.0)
    assert sum(x["permits_deleted"] for x in m.values()) == 0  # P3 is deleted but has no filing date: no month to count it in


def test_citibike_station_month_mart_ranks_the_busiest_station_first(spark, built):
    m = {(x["year_month"], x["start_station_key"]): x for x in rows(spark, "select * from gold_t.mart_citibike_station_month")}
    assert set(m) == {("2025-11", "S1"), ("2025-11", "S2"), ("2025-12", "-1")}
    s1, s2 = m[("2025-11", "S1")], m[("2025-11", "S2")]
    assert (s1["trips"], s1["member_trips"], s1["casual_trips"], s1["avg_duration_seconds"]) == (2, 2, 0, 450.0)
    assert (s2["trips"], s2["casual_trips"], s2["avg_duration_seconds"]) == (1, 1, 1200.0)
    assert (s1["trips_rank_in_month"], s2["trips_rank_in_month"]) == (1, 2)
    assert s1["station_name"] == "Main St" and s1["latitude"] == pytest.approx(40.70)
    assert m[("2025-12", "-1")]["unknown_rider_trips"] == 1 and m[("2025-12", "-1")]["trips_rank_in_month"] == 1


def test_city_monthly_summary_puts_every_source_on_one_row_per_month(spark, built):
    m = {x["year_month"]: x for x in rows(spark, "select * from gold_t.mart_city_monthly_summary")}
    assert set(m) == {"1999-05", "2004-01", "2025-10", "2025-11", "2025-12"}
    nov = m["2025-11"]
    assert (nov["requests_311"], nov["requests_311_closed"], nov["permits_filed"], nov["permits_issued"]) == (4, 2, 1, 2)
    assert nov["taxi_trips"] == 4 and nov["avg_taxi_trip_minutes"] == pytest.approx(20.0)  # (20 + 30 + 10) / 3 trips with a dropoff
    assert nov["citibike_trips"] == 3 and nov["avg_citibike_trip_minutes"] == pytest.approx((900 + 1200) / 60 / 3)
    dec = m["2025-12"]  # only taxis and Citi Bike have December data
    assert (dec["requests_311"], dec["permits_filed"], dec["taxi_trips"], dec["citibike_trips"]) == (0, 0, 1, 1)
    assert dec["avg_taxi_trip_minutes"] == pytest.approx(40.0) and dec["avg_citibike_trip_minutes"] == pytest.approx(1.0)
    assert m["2025-10"]["permits_filed"] == 1 and m["2025-10"]["avg_taxi_trip_minutes"] is None  # no taxi data: no average, not 0


# ------------------------------------------------------------------------------ dbt_expectations, compiled by dbt itself


def have_dbt_and_packages():
    return (shutil.which("dbt") is not None and (PROJECT / "dbt_packages" / "dbt_expectations").exists()
            and (PROJECT / "dbt_packages" / "dbt_utils").exists() and (PROJECT / "dbt_packages" / "dbt_date").exists())


@pytest.fixture(scope="module")
def compiled_expectations():
    """dbt compiles the tagged tests to plain Spark SQL (with dbt's local Spark session adapter, so no warehouse is
    needed). Skipped unless dbt-spark and the installed packages (`dbt deps`) are available."""
    if not have_dbt_and_packages():
        pytest.skip("dbt and the dbt packages are not installed here (run `dbt deps`)")
    try:
        import dbt.adapters.spark  # noqa: F401
    except ImportError:
        pytest.skip("dbt-spark is not installed")
    tmp = Path(tempfile.mkdtemp(prefix="dbt-expect-"))
    try:
        proj = tmp / "proj"
        shutil.copytree(PROJECT, proj, ignore=shutil.ignore_patterns("target", "logs", "docs_site", "__pycache__"))
        sources = proj / "models" / "sources.yml"  # the Spark adapter has no target.database
        sources.write_text(re.sub(r"\n\s*database:.*", "", sources.read_text()))
        profiles = tmp / "profiles"
        profiles.mkdir()
        (profiles / "profiles.yml").write_text(
            "nyc_gold:\n  target: local\n  outputs:\n    local:\n      type: spark\n      method: session\n"
            "      schema: gold_t\n      host: NA\n      threads: 1\n")
        env = {**os.environ, "DBT_PROFILES_DIR": str(profiles), "DO_NOT_TRACK": "1"}
        done = subprocess.run(["dbt", "compile", "--select", "tag:expectations", "--target", "local",
                               "--project-dir", str(proj)], cwd=tmp, env=env, capture_output=True, text=True, timeout=900)
        assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-1000:]
        out = {p.stem: p.read_text() for p in (proj / "target" / "compiled" / "nyc_gold").rglob("*.sql")}
        yield out
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def expectation_count():
    n = 0
    for doc in gold_yaml():
        for m in doc.get("models", []):
            tests = list(m.get("data_tests", [])) + [t for c in m.get("columns", []) for t in c.get("data_tests", [])]
            n += sum(1 for t in tests if isinstance(t, dict) and any(k.startswith("dbt_expectations.") for k in t))
    return n


def test_every_dbt_expectations_test_is_tagged_and_uses_the_package(built):
    assert expectation_count() >= 25
    for doc in gold_yaml():
        for m in doc.get("models", []):
            tests = list(m.get("data_tests", [])) + [t for c in m.get("columns", []) for t in c.get("data_tests", [])]
            for t in tests:
                if isinstance(t, dict):
                    (name, body), = t.items()
                    if name.startswith("dbt_expectations."):
                        assert "expectations" in body["config"]["tags"], f"{m['name']}: {name} is not tagged"


def test_the_compiled_expectations_pass_on_good_data(spark, built, compiled_expectations):
    assert len(compiled_expectations) == expectation_count()
    for name, sql in compiled_expectations.items():
        failing = spark.sql(sql).collect()
        assert failing == [], f"{name} returned {failing[:3]}"


def test_the_expectations_catch_bad_data(spark, built, compiled_expectations):
    """Negative control: break a fact on purpose and the matching expectation must return rows."""
    pair = next(sql for sql in compiled_expectations.values()  # dbt hashes the file names: find it by its content
                if "fact_tlc_trips_daily" in sql and "trips_with_duration" in sql)
    spark.table("gold_t.fact_tlc_trips_daily").write.mode("overwrite").saveAsTable("gold_t.fact_tlc_bak")
    try:
        # more trips with a duration than trips: impossible
        spark.table("gold_t.fact_tlc_bak").selectExpr(
            "date_key", "service_key", "pickup_zone_key", "year_month", "trips", "trips + 5 as trips_with_duration",
            "total_duration_minutes").write.mode("overwrite").saveAsTable("gold_t.fact_tlc_trips_daily")
        assert len(spark.sql(pair).collect()) == 4  # every group is now wrong
    finally:
        spark.table("gold_t.fact_tlc_bak").write.mode("overwrite").saveAsTable("gold_t.fact_tlc_trips_daily")
        spark.sql("drop table if exists gold_t.fact_tlc_bak")
    assert spark.sql(pair).collect() == []

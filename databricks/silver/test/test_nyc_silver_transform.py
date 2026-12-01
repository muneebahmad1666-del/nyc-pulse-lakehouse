"""Tests for the silver transformations on a small local Spark session.

They need pyspark and Java on your machine; if Spark cannot start they are skipped.
Run:  pip install pytest pyspark && pytest -q test_nyc_silver_transform.py
"""

import json
from datetime import date

import nyc_silver_lib as lib
import pytest

pytest.importorskip("pyspark")

import nyc_silver as sn
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType


@pytest.fixture(scope="module")
def spark():
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("silver-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as e:  # noqa: BLE001 - no Java or no Spark here: skip, do not fail
        pytest.skip(f"local Spark cannot start: {e}")
    yield session
    session.stop()


def frame(spark, columns, rows):
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    return spark.createDataFrame(rows, schema)


# ------------------------------------------------------------------------------ permits

PERMIT_COLUMNS = [
    "permit_si_no", "borough", "permit_status", "filing_date", "issuance_date", "latitude",
    "permittee_s_first_name", "permittee_s_phone", "permittee_s_license", "owner_s_last_name",
    "id", "updated_at", "deleted_at", "_month", "_day", "_source_file",
]


def permit_rows():
    return [
        ("100", " BROOKLYN ", "issued", "06/17/2020", "06/17/2020", "40.7", "ANN", "555-1", "LIC1", "SMITH",
         "1", "2020-06-17 00:00:00+00", None, "2020-06", "2020-06-17", "f1"),
        ("100", "BROOKLYN", "re-issued", "06/17/2020", "06/17/2020", "40.7", "ANN", "555-1", "LIC1", "SMITH",
         "1", "2025-11-05 00:00:00+00", None, "2025-11", "2025-11-05", "f2"),  # a later change of the same permit
        ("200", "queens", "ISSUED", "2004-01-26", "2004-01-26", None, None, None, None, None,
         "2", "2025-11-06 00:00:00+00", "2025-11-06 00:00:00+00", "2025-11", "2025-11-06", "f3"),  # ISO, deleted
        (None, "BRONX", "ISSUED", "06/17/2020", None, None, None, None, None, None,
         "3", "2020-01-01 00:00:00+00", None, "2020-01", "2020-01-01", "f4"),  # no key
    ]


def test_permits_are_typed_masked_deduplicated_and_bad_rows_are_quarantined(spark):
    good, bad = sn.transform_permits(frame(spark, PERMIT_COLUMNS, permit_rows()), "salt")
    by_key = {r["permit_si_no"]: r for r in good.collect()}

    assert set(by_key) == {"100", "200"}  # one row per permit
    assert by_key["100"]["permit_status"] == "RE-ISSUED"  # the later change won
    assert by_key["100"]["updated_at"].year == 2025
    assert by_key["100"]["borough"] == "Brooklyn" and by_key["200"]["borough"] == "Queens"
    assert by_key["100"]["is_deleted"] is False and by_key["200"]["is_deleted"] is True
    assert by_key["100"]["filing_date"] == date(2020, 6, 17)  # M/D/Y text
    assert by_key["200"]["filing_date"] == date(2004, 1, 26)  # ISO text
    assert by_key["100"]["latitude"] == pytest.approx(40.7)

    # masking: no personal column survives, the licence is only a salted hash
    for column in lib.PERMIT_PII:
        assert column not in good.columns
    assert "_day" not in good.columns  # the silver permits schema does not change
    licence = by_key["100"]["permittee_license_hash"]
    assert licence is not None and len(licence) == 64 and licence != "LIC1"
    assert by_key["200"]["permittee_license_hash"] is None

    # quarantine: the keyless row, with its day (so a day window can be replaced), and no personal data
    assert [r["_reject_reason"] for r in bad.collect()] == ["missing_permit_key"]
    assert set(bad.columns) == {"_reject_reason", "permit_si_no", "_month", "_day", "_source_file"}


def test_permits_without_a_day_column_still_work(spark):
    cols = [c for c in PERMIT_COLUMNS if c != "_day"]
    rows = [tuple(v for c, v in zip(PERMIT_COLUMNS, r) if c != "_day") for r in permit_rows()]
    good, bad = sn.transform_permits(frame(spark, cols, rows), "salt")
    assert good.count() == 2 and "_day" not in bad.columns


# ------------------------------------------------------------------------------ 311


def test_311_reads_the_json_masks_addresses_and_quarantines_bad_rows(spark):
    base = {
        "agency": "NYPD", "complaint_type": "Noise - Residential", "borough": "BROOKLYN", "status": "Closed",
        "incident_address": "1 MAIN ST", "latitude": "40.123456", "longitude": "-73.987654",
    }

    def row(extra, ingested="2024-02-01 10:00:00"):
        return (json.dumps({**base, **extra}), "2024-01", "2024-01-05", "f1", ingested)

    rows = [
        row({"unique_key": "1", "created_date": "2024-01-05T10:00:00.000", "closed_date": "2024-01-06T10:00:00.000"}),
        row({"unique_key": "1", "created_date": "2024-01-05T10:00:00.000", "closed_date": "2024-01-07T10:00:00.000"},
            ingested="2024-02-02 10:00:00"),
        row({"unique_key": "2", "created_date": "not a date"}),
        row({"unique_key": "3", "created_date": "2024-01-05T10:00:00", "closed_date": "2024-01-04T10:00:00"}),
    ]
    cols = ["raw_json", "_month", "_day", "_source_file", "_ingested_at"]
    good, bad = sn.transform_311(frame(spark, cols, rows))
    got = good.collect()

    assert [r["unique_key"] for r in got] == ["1"]  # the duplicate was removed
    row_1 = got[0]
    assert row_1["closed_date"].day == 7  # and the latest ingested version won
    assert row_1["borough"] == "Brooklyn" and row_1["complaint_type"] == "NOISE - RESIDENTIAL"
    assert row_1["latitude_rounded"] == pytest.approx(40.123)
    assert row_1["longitude_rounded"] == pytest.approx(-73.988)
    assert "incident_address" not in good.columns  # masking: the street address is not copied
    assert {r["_reject_reason"] for r in bad.collect()} == {"bad_created_date", "closed_before_created"}


def test_311_numbers_and_broken_json_in_the_raw_text(spark):
    rows = [
        ('{"unique_key": 55, "created_date": "2024-01-05T10:00:00", "latitude": 40.7, "longitude": -73.9}',
         "2024-01", "2024-01-05", "f1", "t"),  # numbers, not text, in the JSON
        ("this is not json", "2024-01", "2024-01-05", "f1", "t"),
    ]
    cols = ["raw_json", "_month", "_day", "_source_file", "_ingested_at"]
    good, bad = sn.transform_311(frame(spark, cols, rows))
    got = good.collect()
    assert [r["unique_key"] for r in got] == ["55"]
    assert got[0]["latitude_rounded"] == pytest.approx(40.7)
    assert [r["_reject_reason"] for r in bad.collect()] == ["missing_key"]


# ------------------------------------------------------------------------------ Citi Bike

BIKE_COLUMNS = [
    "ride_id", "started_at", "ended_at", "rideable_type", "member_casual", "start_station_id",
    "start_station_name", "start_lat", "start_lng", "starttime", "stoptime", "usertype", "bikeid",
    "birth_year", "gender", "start_station_latitude", "_month", "_day", "_source_file",
]


def bike_row(**kw):
    row = dict.fromkeys(BIKE_COLUMNS)
    row.update(kw)
    return tuple(row[c] for c in BIKE_COLUMNS)


def test_citibike_old_and_new_column_names_become_one_schema(spark):
    rows = [
        bike_row(ride_id="R1", started_at="2025-11-01 08:00:00.123", ended_at="2025-11-01 08:10:00.456",
                 rideable_type="electric_bike", member_casual="member", start_station_id="S1", start_lat="40.7",
                 _month="2025-11", _day="2025-11-01", _source_file="f1"),
        bike_row(starttime="2019-04-01 00:00:03.3830", stoptime="2019-04-01 00:10:03.1", usertype="Subscriber",
                 bikeid="777", birth_year="1980", gender="1", start_station_id="S2",
                 start_station_latitude="40.8", _month="2019-04", _day="2019-04-01", _source_file="f2"),
        bike_row(ride_id="R1", started_at="2025-11-01 08:00:00.123", ended_at="2025-11-01 08:10:00.456",
                 member_casual="member", start_station_id="S1", _month="2025-11", _day="2025-11-01",
                 _source_file="f9"),  # the same ride twice
        bike_row(ride_id="R3", started_at="2025-11-01 09:00:00", ended_at="2025-11-01 08:00:00",
                 _month="2025-11", _day="2025-11-01", _source_file="f1"),  # ends before it starts
        bike_row(ride_id="R4", ended_at="2025-11-01 09:00:00", _month="2025-11", _day="2025-11-01",
                 _source_file="f1"),  # no start time
    ]
    good, bad = sn.transform_citibike(frame(spark, BIKE_COLUMNS, rows))
    got = good.collect()

    assert len(got) == 2  # R1 once, plus the old-schema ride
    new = next(r for r in got if r["ride_id"] == "R1")
    old = next(r for r in got if r["bike_id"] == "777")
    assert new["duration_seconds"] == 600 and new["rider_type"] == "member"
    assert old["started_at"].year == 2019 and old["rider_type"] == "member"  # Subscriber -> member
    assert old["start_lat"] == pytest.approx(40.8)  # start_station_latitude -> start_lat
    assert "birth_year" not in good.columns and "gender" not in good.columns  # masking
    assert {r["_reject_reason"] for r in bad.collect()} == {"end_before_start", "bad_start_time"}


# ------------------------------------------------------------------------------ TLC

TLC_COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "pulocationid", "dolocationid", "_month"]


def test_tlc_trips_outside_the_file_month_or_unreadable_are_quarantined(spark):
    rows = [
        ("2025-11-03 10:00:00", "2025-11-03 10:20:00", "132", "236", "2025-11"),
        ("2008-12-31 23:59:59", "2009-01-01 00:10:00", "1", "2", "2025-11"),  # years away from its file
        ("garbage", None, "1", "2", "2025-11"),
        ("2025-11-04 10:00:00", "2025-11-04 09:00:00", "1", "2", "2025-11"),  # ends before it starts
    ]
    good, bad = sn.transform_tlc(frame(spark, TLC_COLUMNS, rows), "yellow")
    got = good.collect()
    assert len(got) == 1 and got[0]["service"] == "yellow" and got[0]["pu_location_id"] == 132
    assert {r["_reject_reason"] for r in bad.collect()} == {
        "outside_file_month", "bad_pickup_time", "end_before_start",
    }


def test_tlc_fhv_uses_its_own_column_names_and_may_have_no_dropoff(spark):
    cols = ["pickup_datetime", "dropoff_datetime", "pulocationid", "dolocationid", "_month"]
    good, bad = sn.transform_tlc(
        frame(spark, cols, [("2025-11-03 10:00:00", None, "5", None, "2025-11")]), "fhv"
    )
    assert good.count() == 1 and bad.count() == 0


def test_the_four_tlc_services_become_one_cached_frame(spark):
    yellow = frame(spark, TLC_COLUMNS, [("2025-11-03 10:00:00", "2025-11-03 10:20:00", "132", "236", "2025-11")])
    fhv_cols = ["pickup_datetime", "dropoff_datetime", "pulocationid", "dolocationid", "_month"]
    fhv = frame(spark, fhv_cols, [("2025-11-03 11:00:00", None, "5", None, "2025-11"),
                                  ("garbage", None, "5", None, "2025-11")])
    split = sn.transform_tlc_all([("yellow", yellow), ("fhv", fhv)])
    assert sorted(r["service"] for r in split.good.collect()) == ["fhv", "yellow"]
    assert split.bad.count() == 1
    assert sn.stats_of(split.tagged) == (3, 2)  # rows in, rows that pass: counted in one pass


# ------------------------------------------------------------------------------ commit: one read, right counts


class RecordingCtx:
    """Stands in for Ctx: collects what would be written instead of writing Delta."""

    def __init__(self):
        self.writes = {}


def test_commit_split_counts_once_and_writes_good_and_quarantine(spark, monkeypatch):
    ctx = RecordingCtx()

    def fake_write(c, table, df, predicate):
        c.writes[table] = (df.count(), predicate)

    monkeypatch.setattr(sn, "write_window", fake_write)
    base = {"agency": "NYPD", "complaint_type": "X", "borough": "QUEENS", "status": "Closed"}
    j = lambda **kw: json.dumps({**base, **kw})  # noqa: E731
    rows = [
        (j(unique_key="1", created_date="2024-01-05T10:00:00"), "2024-01", "2024-01-05", "f", "2024-02-01 00:00:00"),
        (j(unique_key="1", created_date="2024-01-05T10:00:00"), "2024-01", "2024-01-05", "f", "2024-02-02 00:00:00"),
        (j(unique_key="2", created_date="2024-01-05T10:00:00"), "2024-01", "2024-01-05", "f", "2024-02-01 00:00:00"),
        (j(unique_key="3", created_date="nope"), "2024-01", "2024-01-05", "f", "2024-02-01 00:00:00"),
    ]
    cols = ["raw_json", "_month", "_day", "_source_file", "_ingested_at"]
    split = sn.transform_311(frame(spark, cols, rows))
    result = sn.commit_split(ctx, "nyc311", split, "PRED")
    assert result == {"rows_in": 4, "rows_out": 2, "rows_quarantined": 1}  # 4 - 2 good - 1 bad = 1 duplicate
    assert ctx.writes["nyc311"] == (2, "PRED") and ctx.writes["nyc311_quarantine"] == (1, "PRED")


def test_commit_split_does_nothing_for_an_empty_window(spark, monkeypatch):
    ctx = RecordingCtx()
    monkeypatch.setattr(sn, "write_window", lambda *a: pytest.fail("nothing must be written"))
    cols = ["raw_json", "_month", "_day", "_source_file", "_ingested_at"]
    split = sn.transform_311(frame(spark, cols, []))
    assert sn.commit_split(ctx, "nyc311", split, "PRED") == {"rows_in": 0, "rows_out": None, "rows_quarantined": None}
"""Silver job (PySpark): clean, standardise and validate the bronze Delta tables. Fast version.

Silver is where the data becomes trustworthy:
  cleansing        trim text, empty -> null, one date format
  standardisation  real types, one Citi Bike schema (old and new columns), one borough spelling
  validation       bad rows go to <table>_quarantine with a reason (never silently dropped)
  deduplication    permits: latest version per permit_si_no; 311 and Citi Bike: one row per key
  merges (CDC)     permits: MERGE the change rows into a current-state table
  masking          names, phones, licences and personal addresses never reach silver;
                   the permittee licence becomes a salted hash; 311 coordinates are rounded
  schema handling  311 comes from two datasets; Citi Bike and TLC changed their columns

Tables, in s3://BUCKET/<env>/tables/silver/ (and <catalog>.silver.<name>):
  permits, permits_quarantine, nyc311, nyc311_quarantine, citibike_trips, citibike_trips_quarantine,
  tlc_trips, tlc_trips_quarantine (yellow, green, fhv, fhvhv in one table; column `service`)
Run log: s3://BUCKET/<env>/state/silver_run_log (rows in, rows out, quarantined, duplicates).

HOW IT RUNS (the speed design)
  chunk (Airflow, one Databricks run) -> BATCH = one month of 311 / Citi Bike / TLC. Months are independent,
  so --parallel N runs N months at the same time on the same cluster.
  Inside a batch, bronze is read ONCE: the typed + tagged rows are cached, counted in one aggregation, and
  both the good rows and the quarantine rows are written from that cache (no re-read, no read-back count).
  Permits (CDC) have two modes:
    --mode batch   one MERGE per window / month / day (--grain), in date order, one at a time
    --mode stream  Structured Streaming over the bronze permits table: trigger(availableNow=True), micro-batches
                   of --max-files-per-trigger files, foreachBatch does clean -> dedup -> MERGE. The MERGE only
                   updates a permit when the incoming updated_at is not older than the stored one, so the order of
                   the micro-batches cannot corrupt the current state.

Examples:
  --env dev  --start 2025-11-01 --end 2025-11-30 --grain day
  --env prod --start 2019-02-01 --end 2025-10-31 --sources permits --grain window
  --env prod --start 2025-11-01 --end 2026-10-31 --sources permits --mode stream
  --env prod --start 2019-02-01 --end 2026-10-31 --sources 311,citibike,tlc --parallel 6 --optimize
Re-running a window is safe: silver rows of that window are replaced (permits are merged again).
"""

import argparse
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from functools import reduce

try:  # a Python script task may not put its own folder on the path
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
except NameError:  # notebooks have no __file__
    pass

import nyc_silver_lib as lib
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

DEFAULT_BUCKET = os.environ.get(
    "NYC_BUCKET", "tb-scale-lakehouse-852824353987-us-east-1-an"
)
SOURCES = ("permits", "311", "citibike", "tlc")
TLC_SERVICES = ["yellow", "green", "fhv", "fhvhv"]
CACHE = StorageLevel.MEMORY_AND_DISK
_TYPES = {"string": StringType(), "long": LongType(), "timestamp": TimestampType()}
LOG_SCHEMA = StructType([StructField(n, _TYPES[k], True) for n, k in lib.LOG_FIELDS])
J311_SCHEMA = StructType([StructField(f, StringType(), True) for f in lib.J311_FIELDS])

# Settings applied at run time. (spark.sql.shuffle.partitions=auto and Photon are set on the cluster by
# nyc_silver_plan.py, because "auto" only exists on Databricks.)
RUNTIME_CONF = {
    "spark.sql.adaptive.enabled": "true",  # AQE: coalesce small shuffle partitions, fix skew
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.databricks.delta.optimizeWrite.enabled": "true",  # fewer, bigger files per write
    "spark.databricks.delta.autoCompact.enabled": "true",
    "spark.databricks.delta.schema.autoMerge.enabled": "true",
}


def tune_spark(spark):
    """Best effort: a setting this Spark does not know is ignored."""
    for key, value in RUNTIME_CONF.items():
        try:
            spark.conf.set(key, value)
        except Exception:  # noqa: BLE001
            pass


# ----------------------------------------------------------------------------- column helpers


def clean_text(name):
    """Trimmed text, empty -> null."""
    c = F.trim(F.col(f"`{name}`"))
    return F.when(c == "", F.lit(None)).otherwise(c)


def try_ts(name):
    """Text column -> timestamp, null when it cannot be read.

    Handles ISO text, Postgres text with a short offset ('2025-11-05 00:00:00+00') and M/D/YYYY styles.
    coalesce stops at the first readable format, so common formats cost one parse attempt.
    """
    # '+00' at the end of a time becomes '+00:00', which Spark reads for certain
    q = f"regexp_replace(trim(`{name}`), '(?<=:[0-9]{{2}})([+-][0-9]{{2}})$', '$1:00')"
    return F.coalesce(
        F.expr(f"try_cast({q} AS timestamp)"),
        F.expr(f"try_to_timestamp({q}, 'M/d/yyyy H:mm:ss')"),
        F.expr(f"try_to_timestamp({q}, 'M/d/yyyy H:mm')"),
        F.expr(f"try_to_timestamp({q}, 'MM/dd/yyyy')"),
    )


def try_date(name):
    """Text column -> date, for the two formats found in the permits data."""
    q = f"trim(`{name}`)"
    return F.to_date(
        F.coalesce(
            F.expr(f"try_to_timestamp({q}, 'MM/dd/yyyy')"),
            F.expr(f"try_to_timestamp({q}, 'yyyy-MM-dd')"),
        )
    )


def first_ts(df, candidates):
    """First readable timestamp among the columns that exist (old and new names)."""
    cols = [try_ts(c) for c in lib.present(candidates, df.columns)]
    return F.coalesce(*cols) if cols else F.lit(None).cast("timestamp")


def txt(df, candidates):
    cols = [clean_text(c) for c in lib.present(candidates, df.columns)]
    return F.coalesce(*cols) if cols else F.lit(None).cast("string")


def num(df, candidates, kind="double"):
    cols = [
        F.expr(f"try_cast(trim(`{c}`) AS {kind})")
        for c in lib.present(candidates, df.columns)
    ]
    return F.coalesce(*cols) if cols else F.lit(None).cast(kind)


def std_borough(col):
    b = F.upper(F.trim(F.col(col)))
    return F.when(
        b.isin("BRONX", "BROOKLYN", "MANHATTAN", "QUEENS", "STATEN ISLAND"),
        F.initcap(F.lower(b)),
    )


# ----------------------------------------------------------------------------- reject handling


def tag_rejects(df, rules):
    """Adds _reject_reason. rules: [(reason, condition that is True for a BAD row)], first match wins."""
    reason = F.lit(None).cast("string")
    for name, bad in reversed(rules):
        reason = F.when(bad, F.lit(name)).otherwise(reason)
    return df.withColumn("_reject_reason", reason)


def split_tagged(tagged, keep_cols):
    """(good rows, bad rows). Bad rows keep only keep_cols, so no personal data leaks."""
    good = tagged.where(F.col("_reject_reason").isNull()).drop("_reject_reason")
    bad = tagged.where(F.col("_reject_reason").isNotNull()).select(
        "_reject_reason", *keep_cols
    )
    return good, bad


def split_rejects(df, rules, keep_cols):
    return split_tagged(tag_rejects(df, rules), keep_cols)


def keep_latest(df, key_cols, order_cols):
    """One row per key: the one that sorts first by order_cols, newest first."""
    w = Window.partitionBy(*key_cols).orderBy(
        *[F.col(c).desc_nulls_last() for c in order_cols]
    )
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


class Split:
    """What a transformation returns. `good, bad = split` still works.

    `tagged` holds every row with its _reject_reason: it is the ONE DataFrame that reads bronze. The caller
    caches it, so good and bad (both built on it) never read bronze again."""

    def __init__(self, tagged, good, bad, deduped=False):
        self.tagged, self.good, self.bad, self.deduped = tagged, good, bad, deduped

    def __iter__(self):
        yield self.good
        yield self.bad


def make_split(tagged, keep_cols, dedup=None):
    good, bad = split_tagged(tagged, keep_cols)
    if dedup is not None:
        good = dedup(good)
    return Split(tagged, good, bad, deduped=dedup is not None)


# ----------------------------------------------------------------------------- transformations
# Each takes a bronze DataFrame and returns a Split. They only use columns that exist.


def transform_permits(df, salt):
    have = set(df.columns)
    cols = [clean_text(c).alias(c) for c in lib.present(lib.PERMIT_TEXT, have)]
    cols += [try_date(c).alias(c) for c in lib.present(lib.PERMIT_DATES, have)]
    cols += [
        F.expr(f"try_cast(trim(`{c}`) AS double)").alias(c)
        for c in lib.present(lib.PERMIT_DOUBLES, have)
    ]
    if "permittee_s_license" in have:  # the licence becomes a salted hash: joinable, not readable
        cols.append(
            F.sha2(F.concat(F.lit(salt), clean_text("permittee_s_license")), 256).alias(
                "permittee_license_hash"
            )
        )
    cols += [
        F.expr("try_cast(trim(`id`) AS bigint)").alias("id"),
        try_ts("updated_at").alias("updated_at"),
        try_ts("deleted_at").alias("deleted_at"),
        F.col("_month"),
        F.col("_source_file"),
    ]
    if "_day" in have:  # kept for the quarantine rows only, so a day window can be replaced exactly
        cols.append(F.col("_day"))
    typed = df.select(*cols)
    if "borough" in typed.columns:
        typed = typed.withColumn("borough", std_borough("borough"))
    if "permit_status" in typed.columns:
        typed = typed.withColumn("permit_status", F.upper(F.col("permit_status")))
    typed = typed.withColumn("is_deleted", F.col("deleted_at").isNotNull())
    tagged = tag_rejects(
        typed,
        [
            ("missing_permit_key", F.col("permit_si_no").isNull()),
            ("bad_updated_at", F.col("updated_at").isNull()),
        ],
    )
    keep = ["permit_si_no", "_month"] + (["_day"] if "_day" in have else [])
    keep.append("_source_file")
    good, bad = split_tagged(tagged, keep)
    good = keep_latest(good.drop("_day"), ["permit_si_no"], ["updated_at", "id"])
    return Split(tagged, good, bad, deduped=True)


def transform_311(df):
    # the JSON text is parsed ONCE into 15 columns (get_json_object per field parsed it 13 times)
    raw = df.select(
        F.from_json(F.col("raw_json"), J311_SCHEMA).alias("j"),
        F.col("_month"),
        F.col("_day"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    ).select("j.*", "_month", "_day", "_source_file", "_ingested_at")
    typed = raw.select(
        F.trim("unique_key").alias("unique_key"),
        F.expr("try_cast(trim(`created_date`) AS timestamp)").alias("created_date"),
        F.expr("try_cast(trim(`closed_date`) AS timestamp)").alias("closed_date"),
        F.trim("agency").alias("agency"),
        F.trim("agency_name").alias("agency_name"),
        F.upper(F.trim("complaint_type")).alias("complaint_type"),
        F.trim("descriptor").alias("descriptor"),
        F.trim("location_type").alias("location_type"),
        F.trim("incident_zip").alias("incident_zip"),
        F.trim("city").alias("city"),
        std_borough("borough").alias("borough"),
        F.upper(F.trim("status")).alias("status"),
        F.trim("open_data_channel_type").alias("channel"),
        # masking: street addresses are not copied; coordinates are rounded to about 100 m
        F.round(F.expr("try_cast(trim(`latitude`) AS double)"), 3).alias("latitude_rounded"),
        F.round(F.expr("try_cast(trim(`longitude`) AS double)"), 3).alias("longitude_rounded"),
        F.col("_month"),
        F.col("_day"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )
    tagged = tag_rejects(
        typed,
        [
            ("missing_key", F.col("unique_key").isNull() | (F.col("unique_key") == "")),
            ("bad_created_date", F.col("created_date").isNull()),
            ("closed_before_created", F.col("closed_date") < F.col("created_date")),
        ],
    )
    return make_split(
        tagged,
        ["unique_key", "created_date", "_month", "_day", "_source_file"],
        dedup=lambda g: keep_latest(g, ["unique_key"], ["_ingested_at"]).drop("_ingested_at"),
    )


def transform_citibike(df):
    started = first_ts(df, ["started_at", "starttime", "start_time"])
    ended = first_ts(df, ["ended_at", "stoptime", "stop_time", "end_time"])
    member = F.lower(txt(df, ["member_casual", "usertype"]))
    base = df.select(
        txt(df, ["ride_id"]).alias("ride_id"),
        txt(df, ["bikeid"]).alias("bike_id"),
        started.alias("started_at"),
        ended.alias("ended_at"),
        txt(df, ["start_station_id"]).alias("start_station_id"),
        txt(df, ["start_station_name"]).alias("start_station_name"),
        txt(df, ["end_station_id"]).alias("end_station_id"),
        txt(df, ["end_station_name"]).alias("end_station_name"),
        num(df, ["start_lat", "start_station_latitude"]).alias("start_lat"),
        num(df, ["start_lng", "start_station_longitude"]).alias("start_lng"),
        num(df, ["end_lat", "end_station_latitude"]).alias("end_lat"),
        num(df, ["end_lng", "end_station_longitude"]).alias("end_lng"),
        F.when(member.isin("member", "subscriber"), "member")
        .when(member.isin("casual", "customer"), "casual")
        .alias("rider_type"),  # birth year and gender (old files only) are deliberately not kept
        txt(df, ["rideable_type"]).alias("bike_type"),
        F.col("_month"),
        F.col("_day"),
        F.col("_source_file"),
    )
    typed = base.withColumn(
        "duration_seconds",
        F.col("ended_at").cast("long") - F.col("started_at").cast("long"),
    ).withColumn(
        "trip_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("ride_id"), F.col("bike_id")),
                F.col("started_at").cast("string"),
                F.col("ended_at").cast("string"),
                F.col("start_station_id"),
                F.col("end_station_id"),
            ),
            256,
        ),
    )
    tagged = tag_rejects(
        typed,
        [
            ("bad_start_time", F.col("started_at").isNull()),
            ("bad_end_time", F.col("ended_at").isNull()),
            ("end_before_start", F.col("ended_at") < F.col("started_at")),
        ],
    )
    # trip_key hashes every field, so duplicates are identical: dropDuplicates needs no sort (a window would)
    return make_split(
        tagged,
        ["ride_id", "started_at", "ended_at", "_month", "_day", "_source_file"],
        dedup=lambda g: g.dropDuplicates(["trip_key"]),
    )


TLC_KEEP = ["service", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "_month"]


def tlc_tagged(df, service):
    pickup = first_ts(df, ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"])
    dropoff = first_ts(df, ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime"])
    typed = df.select(
        F.lit(service).alias("service"),
        pickup.alias("pickup_ts"),
        dropoff.alias("dropoff_ts"),
        num(df, ["pulocationid"], "int").alias("pu_location_id"),
        num(df, ["dolocationid"], "int").alias("do_location_id"),
        F.col("_month"),
    ).withColumn("trip_date", F.to_date("pickup_ts"))
    return tag_rejects(
        typed,
        [
            ("bad_pickup_time", F.col("pickup_ts").isNull()),
            # TLC files hold rows from other months (and a few from years away): quarantine them
            ("outside_file_month", F.date_format("pickup_ts", "yyyy-MM") != F.col("_month")),
            ("end_before_start", F.col("dropoff_ts") < F.col("pickup_ts")),
        ],
    )


def transform_tlc(df, service):
    return make_split(tlc_tagged(df, service), TLC_KEEP)


def transform_tlc_all(frames):
    """frames: [(service, bronze df)]. One union, so good and bad both come from ONE cached DataFrame."""
    tagged = reduce(lambda a, b: a.unionByName(b), [tlc_tagged(df, s) for s, df in frames])
    return make_split(tagged, TLC_KEEP)


# ----------------------------------------------------------------------------- context and IO


@dataclass
class Ctx:
    spark: object
    env: str
    catalog: str
    bucket: str
    salt: str
    register: bool
    max_files: int = 100
    _locks: dict = field(default_factory=dict)
    _guard: threading.Lock = field(default_factory=threading.Lock)
    out: threading.Lock = field(default_factory=threading.Lock)

    def lock(self, name):
        """One lock per table: the FIRST write (which creates the table) must not race with another month."""
        with self._guard:
            return self._locks.setdefault(name, threading.Lock())

    def bronze_path(self, name):
        return f"s3://{self.bucket}/{self.env}/tables/bronze/{name}"

    def silver_path(self, name):
        return f"s3://{self.bucket}/{self.env}/tables/silver/{name}"

    @property
    def log_path(self):
        return f"s3://{self.bucket}/{self.env}/state/silver_run_log"

    @property
    def state_path(self):
        return f"s3://{self.bucket}/{self.env}/state"


def read_bronze(ctx, table, predicate):
    from delta.tables import DeltaTable

    path = ctx.bronze_path(table)
    if not DeltaTable.isDeltaTable(ctx.spark, path):
        return None
    return ctx.spark.read.format("delta").load(path).where(predicate)


def register(ctx, table):
    if ctx.register:
        ctx.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {ctx.catalog}.silver.{table} USING DELTA LOCATION '{ctx.silver_path(table)}'"
        )


def write_window(ctx, table, df, predicate):
    """Replace the rows matching `predicate` with df (the first write creates the table)."""
    from delta.tables import DeltaTable

    path = ctx.silver_path(table)
    writer = df.write.format("delta").option("mergeSchema", "true").partitionBy("_month")
    with ctx.lock(table):
        if not DeltaTable.isDeltaTable(ctx.spark, path):
            writer.mode("append").save(path)
            register(ctx, table)
            return
    writer.mode("overwrite").option("replaceWhere", predicate).save(path)


def merge_permits(ctx, good):
    """MERGE the change rows into the current-state table. A permit is only updated by a change that is not
    older than the stored one, so replays and out-of-order micro-batches cannot go back in time."""
    from delta.tables import DeltaTable

    path = ctx.silver_path("permits")
    with ctx.lock("permits"):
        if not DeltaTable.isDeltaTable(ctx.spark, path):
            good.write.format("delta").mode("append").save(path)
            register(ctx, "permits")
            return
    (
        DeltaTable.forPath(ctx.spark, path)
        .alias("t")
        .merge(good.alias("s"), "t.permit_si_no = s.permit_si_no")
        .whenMatchedUpdateAll(condition="s.updated_at >= t.updated_at")
        .whenNotMatchedInsertAll()
        .execute()
    )


def log_run(ctx, record):
    row = lib.log_tuple(record)
    (
        ctx.spark.createDataFrame([row], schema=LOG_SCHEMA)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(ctx.log_path)
    )


def safe_log(ctx, record):
    try:
        log_run(ctx, record)
        return True
    except Exception as e:  # noqa: BLE001 - the data is already written; report it, do not fail the run
        with ctx.out:
            print(f"  WARNING: could not write the run log: {str(e)[:200]}", flush=True)
        return False


def say(ctx, text):
    with ctx.out:
        print(text, flush=True)


# ----------------------------------------------------------------------------- one unit of work
# Each returns {"rows_in", "rows_out", "rows_quarantined"} or None when there is nothing to do.


def stats_of(tagged):
    """rows in and rows without a reject reason, in ONE pass over the cached frame."""
    row = tagged.agg(
        F.count(F.lit(1)).alias("n"),
        F.count(F.when(F.col("_reject_reason").isNull(), 1)).alias("ok"),
    ).first()
    return int(row["n"]), int(row["ok"])


def commit_split(ctx, table, split, pred, quarantine_pred=None):
    """Cache the tagged rows, count them once, write the good rows and the quarantine rows from the cache."""
    tagged = split.tagged.persist(CACHE)
    good = split.good
    try:
        rows_in, ok = stats_of(tagged)
        if rows_in == 0:
            return {"rows_in": 0, "rows_out": None, "rows_quarantined": None}
        if split.deduped:
            good = good.persist(CACHE)
            rows_out = good.count()
        else:
            rows_out = ok
        write_window(ctx, table, good, pred)
        write_window(ctx, f"{table}_quarantine", split.bad, quarantine_pred or pred)
        return {"rows_in": rows_in, "rows_out": rows_out, "rows_quarantined": rows_in - ok}
    finally:
        tagged.unpersist()
        good.unpersist()


def run_simple(ctx, table, bronze_table, transform, lo, hi, dry):
    """311 and Citi Bike: a day window of bronze -> silver (+ quarantine)."""
    pred = lib.window_predicate(lo, hi)
    df = read_bronze(ctx, bronze_table, pred)
    if df is None:
        return None
    if dry:
        return {"rows_in": df.count(), "rows_out": None, "rows_quarantined": None}
    return commit_split(ctx, table, transform(df), pred)


def run_tlc(ctx, month, lo, dry):
    """Monthly files: runs when the window starts on the 1st. Four services go into one table."""
    if lo.day != 1:
        return None
    pred = lib.month_predicate(month)
    frames = []
    for svc in TLC_SERVICES:
        df = read_bronze(ctx, f"tlc_{svc}_raw", pred)
        if df is not None:
            frames.append((svc, df))
    if not frames:
        return None
    if dry:
        return {"rows_in": sum(df.count() for _, df in frames), "rows_out": None, "rows_quarantined": None}
    return commit_split(ctx, "tlc_trips", transform_tlc_all(frames), pred)


def run_permits(ctx, lo, hi, dry):
    """The CDC step (batch mode): merge the change rows of a window into the current-state table."""
    pred = lib.window_predicate(lo, hi)
    df = read_bronze(ctx, "permits_changes_raw", pred)
    if df is None:
        return None
    if dry:
        return {"rows_in": df.count(), "rows_out": None, "rows_quarantined": None}
    split = transform_permits(df, ctx.salt)
    tagged, good = split.tagged.persist(CACHE), split.good.persist(CACHE)
    try:
        rows_in, ok = stats_of(tagged)
        if rows_in == 0:
            return {"rows_in": 0, "rows_out": None, "rows_quarantined": None}
        rows_out = good.count()
        merge_permits(ctx, good)
        write_window(ctx, "permits_quarantine", split.bad, pred)
        return {"rows_in": rows_in, "rows_out": rows_out, "rows_quarantined": rows_in - ok}
    finally:
        tagged.unpersist()
        good.unpersist()


def apply_permits_batch(ctx, batch_df, app_id, batch_id, totals):
    """One micro-batch of the permits stream: clean -> dedup -> MERGE, bad rows to quarantine."""
    split = transform_permits(batch_df, ctx.salt)
    tagged, good = split.tagged.persist(CACHE), split.good.persist(CACHE)
    try:
        rows_in, ok = stats_of(tagged)
        if rows_in == 0:
            return
        rows_out = good.count()
        merge_permits(ctx, good)
        (
            split.bad.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .option("txnAppId", f"{app_id}_quarantine")  # idempotent: a retried micro-batch is not written twice
            .option("txnVersion", batch_id)
            .partitionBy("_month")
            .save(ctx.silver_path("permits_quarantine"))
        )
        register(ctx, "permits_quarantine")
        totals["rows_in"] += rows_in
        totals["rows_out"] += rows_out
        totals["rows_quarantined"] += rows_in - ok
    finally:
        tagged.unpersist()
        good.unpersist()


def run_permits_stream(ctx, lo, hi, dry):
    """The CDC step (stream mode): Structured Streaming, micro-batches by file count, one pass (availableNow)."""
    pred = lib.window_predicate(lo, hi)
    df = read_bronze(ctx, "permits_changes_raw", pred)
    if df is None:
        return None
    if dry:
        return {"rows_in": df.count(), "rows_out": None, "rows_quarantined": None}
    from delta.tables import DeltaTable  # imported here so a dry run needs no Delta library

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    app_id = f"silver_permits_{run_id}"
    # a new checkpoint per run: the whole window is read again, and the MERGE guard makes that safe
    checkpoint = f"{ctx.state_path}/checkpoints/{app_id}"
    q_path = ctx.silver_path("permits_quarantine")
    if DeltaTable.isDeltaTable(ctx.spark, q_path):  # a re-run replaces the quarantine rows of the window
        DeltaTable.forPath(ctx.spark, q_path).delete(pred)
    totals = {"rows_in": 0, "rows_out": 0, "rows_quarantined": 0}
    query = (
        ctx.spark.readStream.format("delta")
        .option("maxFilesPerTrigger", ctx.max_files)
        .option("skipChangeCommits", "true")
        .load(ctx.bronze_path("permits_changes_raw"))
        .where(pred)
        .writeStream.foreachBatch(lambda b, i: apply_permits_batch(ctx, b, app_id, i, totals))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return totals


def optimize_tables(ctx, sources, start, end):
    """Compact the small files of the window and cluster the data for the next reads (Databricks)."""
    months = lib.months_in_window(start, end)
    window = f"_month >= '{months[0]}' AND _month <= '{months[-1]}'"
    zorder = {"permits": "permit_si_no", "311": "_day", "citibike": "_day"}
    for source in sources:
        table = lib.SILVER_TABLE[source]
        path = ctx.silver_path(table)
        where = "" if source == "permits" else f" WHERE {window}"
        by = f" ZORDER BY ({zorder[source]})" if source in zorder else ""
        try:
            ctx.spark.sql(f"OPTIMIZE delta.`{path}`{where}{by}")
            say(ctx, f"  optimized {table}")
        except Exception as e:  # noqa: BLE001
            say(ctx, f"  WARNING: could not optimize {table}: {str(e)[:200]}")


# ----------------------------------------------------------------------------- main


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Silver: bronze Delta tables -> clean silver tables")
    p.add_argument("--env", required=True, choices=["dev", "prod"])
    p.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    p.add_argument("--end", required=True, help="last day, YYYY-MM-DD")
    p.add_argument("--sources", default=",".join(SOURCES))
    p.add_argument(
        "--grain",
        default="month",
        choices=["window", "month", "day"],
        help="permits, batch mode only: one merge per window, month or day (day = the CDC demo)",
    )
    p.add_argument(
        "--mode",
        default="batch",
        choices=["batch", "stream"],
        help="permits only: batch = one merge per grain, stream = Structured Streaming micro-batches",
    )
    p.add_argument("--parallel", type=int, default=4, help="months (311, Citi Bike, TLC) processed at the same time")
    p.add_argument("--max-files-per-trigger", type=int, default=100, help="stream mode: bronze files per micro-batch")
    p.add_argument("--optimize", action="store_true", help="OPTIMIZE (and ZORDER) the silver tables at the end")
    p.add_argument("--bucket", default=DEFAULT_BUCKET)
    p.add_argument("--catalog", default=None)
    p.add_argument(
        "--salt",
        default=os.environ.get("NYC_PII_SALT", "nyc-pulse"),
        help="salt for hashed identifiers; set NYC_PII_SALT instead of keeping the default",
    )
    p.add_argument("--no-register", action="store_true")
    p.add_argument("--dry-run", action="store_true", help="only count the bronze rows that would be processed")
    return p.parse_args(argv)


def execute_unit(ctx, args, source, label, lo, hi):
    """Run, print and log one unit. Never raises: returns (failure text or None, run log written)."""
    started, status, message, result = datetime.now(UTC), "OK", "", None
    try:
        if source == "permits":
            if args.mode == "stream":
                result = run_permits_stream(ctx, lo, hi, args.dry_run)
            else:
                result = run_permits(ctx, lo, hi, args.dry_run)
        elif source == "311":
            result = run_simple(ctx, "nyc311", "nyc311_raw", transform_311, lo, hi, args.dry_run)
        elif source == "citibike":
            result = run_simple(
                ctx, "citibike_trips", "citibike_trips_raw", transform_citibike, lo, hi, args.dry_run
            )
        else:
            result = run_tlc(ctx, label, lo, args.dry_run)
    except Exception as e:  # noqa: BLE001 - record the failure, go on with the other units
        status, message = "FAILED", str(e)[:500]
    if result is None and status == "OK":
        status = "NOTHING_TO_DO"
    result = result or {"rows_in": None, "rows_out": None, "rows_quarantined": None}
    rin, rout, rbad = result["rows_in"], result["rows_out"], result["rows_quarantined"]
    dups = rin - rout - rbad if None not in (rin, rout, rbad) else None
    say(
        ctx,
        f"  {source} {label}: {status} in={rin} out={rout} quarantined={rbad} duplicates={dups} {message}",
    )
    log_ok = True
    if not args.dry_run and status != "NOTHING_TO_DO":
        log_ok = safe_log(
            ctx,
            {
                "env": ctx.env,
                "table": source,
                "month": label,
                "rows_in": rin,
                "rows_out": rout,
                "rows_quarantined": rbad,
                "rows_duplicates": dups,
                "status": status,
                "message": message,
                "started_at": started,
                "finished_at": datetime.now(UTC),
            },
        )
    return (f"{source} {label}: {message}" if status == "FAILED" else None), log_ok


def main(argv=None):
    args = parse_args(argv)
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    if start > end:
        raise ValueError(f"--start {start} is after --end {end}")
    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    unknown = [s for s in sources if s not in SOURCES]
    if unknown:
        raise ValueError(f"unknown sources {unknown}; valid sources are {list(SOURCES)}")

    spark = SparkSession.builder.getOrCreate()
    tune_spark(spark)
    ctx = Ctx(
        spark=spark,
        env=args.env,
        catalog=args.catalog or args.env,
        bucket=args.bucket,
        salt=args.salt,
        register=not args.no_register,
        max_files=args.max_files_per_trigger,
    )
    print(
        f"silver env={ctx.env} window={start}..{end} sources={sources} grain={args.grain} "
        f"mode={args.mode} parallel={args.parallel} dry_run={args.dry_run}"
    )

    # permits first, one unit at a time in date order (the CDC rule); the other sources are independent
    # months, so they run side by side
    permit_units, month_units = [], []
    for source in sources:
        if source == "permits":
            grain = "window" if args.mode == "stream" else args.grain
            permit_units += [(source, *u) for u in lib.permit_batches(start, end, grain)]
        else:
            month_units += [(source, *u) for u in lib.month_units(start, end)]

    outcomes = [execute_unit(ctx, args, *u) for u in permit_units]
    if month_units:
        with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
            outcomes += list(pool.map(lambda u: execute_unit(ctx, args, *u), month_units))

    if args.optimize and not args.dry_run:
        optimize_tables(ctx, sources, start, end)

    failed = [f for f, _ in outcomes if f]
    log_failures = sum(0 if ok else 1 for _, ok in outcomes)
    if failed:
        raise RuntimeError(f"{len(failed)} unit(s) failed: " + " | ".join(failed[:5]))
    print(
        "silver finished"
        + (f" ({log_failures} run-log line(s) could not be written)" if log_failures else "")
    )


if __name__ == "__main__":
    main(sys.argv[1:])
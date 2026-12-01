"""Quality gates, run month by month over ALL the data (no sampling). Fast version.

  --gate 1   bronze -> silver: tolerant checks on the raw text, plus a row-count reconciliation with the
             extractor's manifests in S3 (permits and 311 exactly, Citi Bike within 0.5%)
  --gate 2   silver -> gold:   strict checks on the clean silver tables (keys unique, no missing values,
             known categories, dates inside their month)

Every constraint result is appended to s3://BUCKET/<env>/state/quality_results. If any check fails the job
ends with an error, so the next step (silver or gold) does not run. Use --warn-only to record failures
without stopping, for example while you are tuning thresholds.

SPEED
  --engine native (default)  ALL the checks of a table and month run in ONE Spark aggregation (one pass over
                             the data, the row count comes with it, so the manifest reconciliation costs no
                             extra scan). No extra library and any cluster type.
  --engine deequ             the PyDeequ engine (needs the Deequ jar, SPARK_VERSION=3.5, single-user cluster).
  --parallel N               N (source, month) checks at the same time.

  --env dev --gate 1 --start 2025-11-01 --end 2025-11-30
  --env prod --gate 2 --start 2019-02-01 --end 2019-12-31 --sources 311,citibike,tlc,permits --parallel 6
"""

import argparse
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime

os.environ.setdefault("SPARK_VERSION", "3.5")  # PyDeequ reads this when it is imported (deequ engine only)

try:  # a Python script task may not put its own folder on the path
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
except NameError:  # notebooks have no __file__
    pass

import nyc_quality_lib as lib
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

DEFAULT_BUCKET = os.environ.get("NYC_BUCKET", "tb-scale-lakehouse-852824353987-us-east-1-an")
SOURCES = ("permits", "311", "citibike", "tlc")
TLC_SERVICES = ["yellow", "green", "fhv", "fhvhv"]
SILVER_TABLE = {"permits": "permits", "311": "nyc311", "citibike": "citibike_trips", "tlc": "tlc_trips"}
_TYPES = {"string": StringType(), "timestamp": TimestampType()}
RESULT_SCHEMA = StructType([StructField(n, _TYPES[k], True) for n, k in lib.RESULT_FIELDS])


@dataclass
class Ctx:
    spark: object
    env: str
    bucket: str
    raw_prefix: str
    engine: str = "native"
    out: threading.Lock = field(default_factory=threading.Lock)

    def table_path(self, layer, table):
        return f"s3://{self.bucket}/{self.env}/tables/{layer}/{table}"

    @property
    def results_path(self):
        return f"s3://{self.bucket}/{self.env}/state/quality_results"


def read_table(ctx, layer, table, predicate):
    from delta.tables import DeltaTable

    path = ctx.table_path(layer, table)
    if not DeltaTable.isDeltaTable(ctx.spark, path):
        return None
    return ctx.spark.read.format("delta").load(path).where(predicate)


def run_checks_native(df, rules):
    """All the rules of a table in ONE aggregation. Returns (results, row count)."""
    exprs = lib.metric_exprs(rules)
    row = df.agg(*[F.expr(e).alias(a) for a, e in exprs]).first().asDict()
    return lib.evaluate(rules, row), int(row["n"])


def run_checks_deequ(spark, df, rules, label):
    """One PyDeequ verification run: all the rules of a table in a single pass. Returns plain dicts."""
    from pydeequ.checks import Check, CheckLevel
    from pydeequ.verification import VerificationResult, VerificationSuite

    check = Check(spark, CheckLevel.Error, label)
    for r in rules:
        kind, threshold = r["kind"], r["threshold"]
        if kind == "size":
            check = check.hasSize(lambda x, m=r["minimum"]: x >= m)
        elif kind == "complete":
            check = check.isComplete(r["column"])
        elif kind == "completeness":
            check = check.hasCompleteness(r["column"], lambda x, t=threshold: x >= t)
        elif kind == "unique":
            check = check.isUnique(r["column"])
        elif kind == "non_negative":
            check = check.isNonNegative(r["column"])
        elif kind == "satisfies":
            check = check.satisfies(r["expr"], r["name"], lambda x, t=threshold: x >= t)
    result = VerificationSuite(spark).onData(df).addCheck(check).run()
    rows = VerificationResult.checkResultsAsDataFrame(spark, result).collect()
    return [
        {"constraint": row["constraint"], "status": row["constraint_status"], "message": row["constraint_message"] or ""}
        for row in rows
    ]


def run_checks(ctx, df, rules, label):
    """Returns (results, row count). The row count is None for Deequ, which does not report it."""
    if ctx.engine == "deequ":
        return run_checks_deequ(ctx.spark, df, rules, label), None
    return run_checks_native(df, rules)


def record(ctx, gate, source, table, month, constraint, status, message=""):
    return {
        "env": ctx.env,
        "gate": gate,
        "source": source,
        "table": table,
        "month": month,
        "constraint": constraint,
        "status": status,
        "message": message[:500],
        "run_at": datetime.now(UTC),
    }


def check_table(ctx, gate, source, layer, table, month, predicate, rules, results):
    """Checks one table slice, appends the results, returns the number of rows (None when unknown)."""
    df = read_table(ctx, layer, table, predicate)
    if df is None:
        results.append(
            record(ctx, gate, source, table, month, "table_exists", "Failure", f"{layer}.{table} not found")
        )
        return None
    usable = [r for r in (lib.resolve(rule, df.columns) for rule in rules) if r]
    outcomes, rows = run_checks(ctx, df, usable, f"{table} {month}")
    for out in outcomes:
        results.append(record(ctx, gate, source, table, month, out["constraint"], out["status"], out["message"]))
    return rows


# ----------------------------------------------------------------------------- reconciliation


def manifest_rows(ctx, source, month):
    """The row count the extractor wrote in its 'done' note, or None when there is no note to compare with."""
    base = f"s3://{ctx.bucket}/{ctx.raw_prefix}"
    try:
        if source == "permits":
            return ctx.spark.read.json(f"{base}/permits/_manifests/month={month}.json").select("rows").first()[0]
        if source == "311":
            df = ctx.spark.read.json(f"{base}/nyc311/_manifests/day={month}-*.json")
            return df.select(F.sum("detail.rows")).first()[0]
        if source == "citibike":
            return (
                ctx.spark.read.json(f"{base}/citibike/_manifests/month={month}.json").select("detail.rows").first()[0]
            )
    except Exception:  # noqa: BLE001 - no manifest (or a different layout) means nothing to compare with
        return None
    return None


def reconcile(ctx, source, month, bronze_rows, results):
    expected = manifest_rows(ctx, source, month)
    tolerance = 0.005 if source == "citibike" else 0.0
    ok = lib.count_matches(bronze_rows, expected, tolerance)
    if ok is None:
        return
    results.append(
        record(
            ctx, "1", source, "bronze", month, "row_count_matches_manifest",
            "Success" if ok else "Failure", f"bronze={bronze_rows} manifest={expected}",
        )
    )


# ----------------------------------------------------------------------------- the gates
# Each returns the list of results of one (source, month): that is what lets months run in parallel.


def gate1(ctx, source, month, lo, hi):
    results = []
    first, last = lib.month_bounds(month)
    whole_month = lo == first and hi == last
    pred = lib.window_predicate(lo, hi)
    if source == "tlc":
        if lo.day != 1:  # monthly files: checked when the window starts on the 1st
            return results
        for svc in TLC_SERVICES:
            table = f"tlc_{svc}_raw"
            if read_table(ctx, "bronze", table, lib.month_predicate(month)) is None:
                continue
            check_table(ctx, "1", source, "bronze", table, month, lib.month_predicate(month), lib.GATE1["tlc_raw"], results)
        return results
    table = {"permits": "permits_changes_raw", "311": "nyc311_raw", "citibike": "citibike_trips_raw"}[source]
    rows = check_table(ctx, "1", source, "bronze", table, month, pred, lib.GATE1[table], results)
    if whole_month:
        if rows is None:  # Deequ does not report the count; the native engine got it for free
            df = read_table(ctx, "bronze", table, pred)
            rows = df.count() if df is not None else None
        if rows is not None:
            if source == "citibike":  # rows the extractor could not place in a day are in the rejected table
                rejected = read_table(ctx, "bronze", "citibike_rejected_raw", lib.month_predicate(month))
                rows += rejected.count() if rejected is not None else 0
            reconcile(ctx, source, month, rows, results)
    return results


def gate2(ctx, source, month, lo, hi):
    results = []
    table = SILVER_TABLE[source]
    cfg = lib.GATE2[table]
    if cfg["scope"] == "table":  # permits: one check of the whole table, run once at the end
        return results
    if source == "tlc":
        if lo.day != 1:
            return results
        pred = lib.month_predicate(month)
    else:
        pred = lib.window_predicate(lo, hi)
    check_table(ctx, "2", source, "silver", table, month, pred, cfg["rules"], results)
    return results


def write_results(ctx, results):
    rows = [lib.result_tuple(r) for r in results]
    if not rows:
        return
    (
        ctx.spark.createDataFrame(rows, schema=RESULT_SCHEMA)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(ctx.results_path)
    )


# ----------------------------------------------------------------------------- main


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Quality gates")
    p.add_argument("--env", required=True, choices=["dev", "prod"])
    p.add_argument("--gate", required=True, choices=["1", "2"])
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--sources", default=",".join(SOURCES))
    p.add_argument("--bucket", default=DEFAULT_BUCKET)
    p.add_argument("--raw-prefix", default="raw")
    p.add_argument("--engine", default="native", choices=list(lib.ENGINES), help="native = one aggregation per table")
    p.add_argument("--parallel", type=int, default=4, help="(source, month) checks at the same time")
    p.add_argument("--warn-only", action="store_true", help="record failures but do not stop the pipeline")
    return p.parse_args(argv)


def run_task(ctx, gate, task):
    month, lo, hi, source = task
    new = (gate1 if gate == "1" else gate2)(ctx, source, month, lo, hi)
    bad = lib.failures(new)
    with ctx.out:
        if new:
            print(f"  gate {gate} {source} {month}: {len(new)} checks, {len(bad)} failed", flush=True)
        for r in bad:
            print(f"    FAILED {r['table']} {r['constraint']}: {r['message']}", flush=True)
    return new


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
    ctx = Ctx(spark=spark, env=args.env, bucket=args.bucket, raw_prefix=args.raw_prefix, engine=args.engine)
    print(
        f"quality gate={args.gate} env={ctx.env} window={start}..{end} sources={sources} "
        f"engine={args.engine} parallel={args.parallel}"
    )

    tasks = [
        (month, *lib.window_for_month(month, start, end), source)
        for month in lib.months_in_window(start, end)
        for source in sources
    ]
    results = []
    with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
        for new in pool.map(lambda t: run_task(ctx, args.gate, t), tasks):
            results.extend(new)

    if args.gate == "2" and "permits" in sources:  # the whole current-state table, once
        before = len(results)
        check_table(ctx, "2", "permits", "silver", "permits", "all", "1 = 1", lib.GATE2["permits"]["rules"], results)
        for r in lib.failures(results[before:]):
            print(f"    FAILED permits {r['constraint']}: {r['message']}", flush=True)

    write_results(ctx, results)
    bad = lib.failures(results)
    print(f"quality gate {args.gate}: {len(results)} checks, {len(bad)} failed")
    if bad and not args.warn_only:
        raise RuntimeError(
            f"{len(bad)} quality check(s) failed, for example: "
            + " | ".join(f"{r['table']} {r['month']} {r['constraint']}" for r in bad[:3])
        )


if __name__ == "__main__":
    main(sys.argv[1:])
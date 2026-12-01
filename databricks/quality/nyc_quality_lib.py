"""Quality rules and plain helpers for the quality gates. No Spark or PyDeequ imports here, so the
rules can be tested anywhere.

Gate 1 (bronze -> silver): tolerant checks on the RAW text. Some bad rows are expected, because silver
         quarantines them, so these check RATES (for example 99.9% of rows have a start time).
Gate 2 (silver -> gold):   strict checks on the CLEAN tables. Silver already removed bad rows, so a failure
         here means a real problem and stops the gold build.

Two engines run the same rules:
  native  (default) ONE Spark aggregation per table and month computes every metric in a single pass over the
          data (metric_exprs), and evaluate() turns the numbers into Success / Failure. No extra library,
          any cluster type.
  deequ   PyDeequ (needs the Deequ jar, SPARK_VERSION and a single-user cluster).
"""

import calendar
from datetime import date

KINDS = {"size", "complete", "completeness", "unique", "satisfies", "non_negative"}
ENGINES = ("native", "deequ")

# Columns that exist in each silver table (kept in step with nyc_silver.py). A test checks that every
# Gate 2 rule only names columns from this list, which catches typos before a run.
SILVER_COLUMNS = {
    "permits": [
        "permit_si_no", "updated_at", "deleted_at", "is_deleted", "permit_status",
        "issuance_date", "filing_date", "borough", "id", "_month",
    ],
    "nyc311": [
        "unique_key", "created_date", "closed_date", "borough", "status", "complaint_type", "_month", "_day",
    ],
    "citibike_trips": [
        "trip_key", "started_at", "ended_at", "duration_seconds", "rider_type", "start_station_id", "_month", "_day",
    ],
    "tlc_trips": [
        "service", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id", "trip_date", "_month",
    ],
}

BOROUGHS = "'Bronx', 'Brooklyn', 'Manhattan', 'Queens', 'Staten Island'"


def spec(kind, column=None, *, expr=None, name=None, threshold=1.0, columns=None, minimum=1):
    """One rule. `columns` lists every column the rule touches (used to skip rules whose column is missing)."""
    if kind not in KINDS:
        raise ValueError(f"unknown rule kind {kind!r}")
    return {
        "kind": kind,
        "column": column,
        "expr": expr,
        "name": name or (f"{kind}_{column}" if column else kind),
        "threshold": threshold,
        "columns": columns or ([column] if column else []),
        "minimum": minimum,
    }


# ---- Gate 2: strict rules on silver. scope 'month' = checked per month slice, 'table' = once on the whole table
GATE2 = {
    "permits": {
        "scope": "table",
        "rules": [
            spec("size", minimum=1),
            spec("complete", "permit_si_no"),
            spec("unique", "permit_si_no"),  # the MERGE must leave exactly one row per permit
            spec("complete", "updated_at"),
            spec(
                "satisfies",
                expr="permit_status IS NULL OR permit_status IN ('ISSUED','RE-ISSUED','IN PROCESS','REVOKED')",
                name="permit_status_known",
                threshold=0.999,
                columns=["permit_status"],
            ),
            spec(
                "satisfies",
                expr="issuance_date IS NULL OR issuance_date >= DATE'1980-01-01'",
                name="issuance_date_plausible",
                threshold=0.999,
                columns=["issuance_date"],
            ),
        ],
    },
    "nyc311": {
        "scope": "month",
        "rules": [
            spec("size", minimum=1),
            spec("complete", "unique_key"),
            spec("unique", "unique_key"),
            spec("complete", "created_date"),
            spec(
                "satisfies",
                expr=f"borough IS NULL OR borough IN ({BOROUGHS})",
                name="borough_standard",
                threshold=1.0,
                columns=["borough"],
            ),
            spec(
                "satisfies",
                expr="created_date <= current_timestamp()",
                name="created_not_in_future",
                columns=["created_date"],
            ),
        ],
    },
    "citibike_trips": {
        "scope": "month",
        "rules": [
            spec("size", minimum=1),
            spec("complete", "started_at"),
            spec("complete", "ended_at"),
            spec("unique", "trip_key"),
            spec("non_negative", "duration_seconds"),
            spec(
                "satisfies",
                expr="rider_type IS NULL OR rider_type IN ('member','casual')",
                name="rider_type_known",
                columns=["rider_type"],
            ),
        ],
    },
    "tlc_trips": {
        "scope": "month",
        "rules": [  # no key in TLC data, so no uniqueness rule
            spec("size", minimum=1),
            spec("complete", "pickup_ts"),
            spec(
                "satisfies",
                expr="service IN ('yellow','green','fhv','fhvhv')",
                name="service_known",
                columns=["service"],
            ),
            spec(
                "satisfies",
                expr="pu_location_id IS NULL OR (pu_location_id >= 1 AND pu_location_id <= 265)",
                name="pickup_zone_in_range",
                threshold=0.999,
                columns=["pu_location_id"],
            ),
            spec(
                "satisfies",
                expr="date_format(pickup_ts, 'yyyy-MM') = _month",
                name="pickup_inside_file_month",
                columns=["pickup_ts", "_month"],
            ),
        ],
    },
}

# ---- Gate 1: tolerant rules on bronze text. {start}, {end}, {pickup} are replaced by the columns that exist
# (the Citi Bike and TLC column names changed over the years); a rule whose columns are all missing is skipped.
START_CANDIDATES = ["started_at", "starttime", "start_time"]
END_CANDIDATES = ["ended_at", "stoptime", "stop_time", "end_time"]
GATE1 = {
    "permits_changes_raw": [
        spec("size", minimum=1),
        spec("completeness", "permit_si_no", threshold=0.999),
        spec("completeness", "updated_at", threshold=0.999),
        spec(
            "satisfies",
            expr="updated_at RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}'",
            name="updated_at_looks_like_a_date",
            threshold=0.999,
            columns=["updated_at"],
        ),
    ],
    "nyc311_raw": [
        spec("size", minimum=1),
        spec(
            "satisfies",
            expr="get_json_object(raw_json, '$.unique_key') IS NOT NULL",
            name="has_unique_key",
            threshold=0.999,
            columns=["raw_json"],
        ),
        spec(
            "satisfies",
            expr="get_json_object(raw_json, '$.created_date') IS NOT NULL",
            name="has_created_date",
            threshold=0.999,
            columns=["raw_json"],
        ),
    ],
    "citibike_trips_raw": [
        spec("size", minimum=1),
        spec(
            "satisfies",
            expr="{start} IS NOT NULL",
            name="has_start_time",
            threshold=0.999,
            columns=START_CANDIDATES,
        ),
        spec(
            "satisfies",
            expr="{end} IS NOT NULL",
            name="has_end_time",
            threshold=0.999,
            columns=END_CANDIDATES,
        ),
    ],
    "tlc_raw": [  # applied to each of the four tlc_<service>_raw tables
        spec("size", minimum=1),
        spec(
            "satisfies",
            expr="{pickup} IS NOT NULL",
            name="has_pickup_time",
            threshold=0.999,
            columns=["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"],
        ),
    ],
}
PLACEHOLDERS = {
    "{start}": START_CANDIDATES,
    "{end}": END_CANDIDATES,
    "{pickup}": ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"],
}


def resolve(rule, available):
    """Fit a rule to the columns that exist. Returns the rule (with placeholders filled) or None to skip it."""
    have = set(available)
    if rule["kind"] == "size":
        return rule
    expr = rule["expr"]
    if expr and any(p in expr for p in PLACEHOLDERS):
        for placeholder, candidates in PLACEHOLDERS.items():
            if placeholder in expr:
                found = [c for c in candidates if c in have]
                if not found:
                    return None
                expr = expr.replace(placeholder, "coalesce(" + ", ".join(f"`{c}`" for c in found) + ")")
        return {**rule, "expr": expr}
    if rule["columns"] and not all(c in have for c in rule["columns"]):
        return None
    return rule


# ---- the native engine: every metric of a table in ONE aggregation ----------------------------------


def metric_exprs(rules):
    """[(alias, SQL aggregate)] for a list of resolved rules. 'n' is the row count; m<i> and d<i> belong to rule i."""
    out = [("n", "count(*)")]
    for i, r in enumerate(rules):
        kind, col = r["kind"], r.get("column")
        if kind in ("complete", "completeness"):
            out.append((f"m{i}", f"count(`{col}`)"))
        elif kind == "unique":
            out += [(f"m{i}", f"count(`{col}`)"), (f"d{i}", f"count(DISTINCT `{col}`)")]
        elif kind == "non_negative":
            out.append((f"m{i}", f"count(CASE WHEN coalesce(`{col}`, 0) >= 0 THEN 1 END)"))
        elif kind == "satisfies":
            out.append((f"m{i}", f"count(CASE WHEN {r['expr']} THEN 1 END)"))
    return out


def evaluate(rules, values):
    """Turn the numbers of metric_exprs into [{constraint, status, message}] (same shape as the Deequ engine)."""
    n = int(values.get("n") or 0)
    results = []
    for i, r in enumerate(rules):
        kind, name, threshold = r["kind"], r["name"], r["threshold"]
        message = ""
        if kind == "size":
            ok = n >= r["minimum"]
            message = "" if ok else f"{n} rows, at least {r['minimum']} expected"
        elif kind == "unique":
            m, d = int(values.get(f"m{i}") or 0), int(values.get(f"d{i}") or 0)
            ok = m == d
            message = "" if ok else f"{m - d} duplicated values"
        else:
            m = int(values.get(f"m{i}") or 0)
            ratio = 1.0 if n == 0 else m / n
            ok = (m == n) if kind == "complete" else ratio >= threshold
            need = 1.0 if kind == "complete" else threshold
            message = "" if ok else f"{ratio:.5f} of rows pass, {need} expected"
        results.append({"constraint": name, "status": "Success" if ok else "Failure", "message": message})
    return results


# ---- reconciliation and results ---------------------------------------------------------------------


def count_matches(bronze_rows, manifest_rows, tolerance=0.0):
    """True when bronze has the rows the extractor reported, within a fractional tolerance."""
    if manifest_rows is None:
        return None  # nothing to compare with
    if manifest_rows == 0:
        return bronze_rows == 0
    return abs(bronze_rows - manifest_rows) / manifest_rows <= tolerance


RESULT_FIELDS = [
    ("env", "string"),
    ("gate", "string"),
    ("source", "string"),
    ("table", "string"),
    ("month", "string"),
    ("constraint", "string"),
    ("status", "string"),
    ("message", "string"),
    ("run_at", "timestamp"),
]


def result_tuple(record):
    names = [n for n, _ in RESULT_FIELDS]
    extra, missing = set(record) - set(names), set(names) - set(record)
    if extra or missing:
        raise ValueError(f"result record: unexpected {sorted(extra)}, missing {sorted(missing)}")
    return tuple(
        str(record[n]) if kind == "string" and record[n] is not None else record[n]
        for n, kind in RESULT_FIELDS
    )


def failures(records):
    return [r for r in records if r["status"] == "Failure"]


# ---- dates ------------------------------------------------------------------------------------------


def month_bounds(month):
    y, m = map(int, month.split("-"))
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def months_in_window(start, end):
    out, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def window_for_month(month, start, end):
    first, last = month_bounds(month)
    return max(first, start), min(last, end)


def window_predicate(lo, hi):
    months = months_in_window(lo, hi)
    part = (
        f"_month = '{months[0]}'"
        if len(months) == 1
        else f"_month >= '{months[0]}' AND _month <= '{months[-1]}'"
    )
    return f"{part} AND _day >= DATE'{lo}' AND _day <= DATE'{hi}'"


def month_predicate(month):
    return f"_month = '{month}'"
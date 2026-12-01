"""Plain-Python helpers for the silver job (no Spark, easy to test)."""

import calendar
from datetime import date, timedelta

# ---- permits ------------------------------------------------------------------------------------
# Text columns kept in silver (trimmed, empty -> null). Addresses of properties are public record.
PERMIT_TEXT = [
    "permit_si_no",
    "job",
    "job_doc",
    "job_type",
    "borough",
    "bin",
    "house",
    "street_name",
    "block",
    "lot",
    "community_board",
    "zip_code",
    "bldg_type",
    "residential",
    "special_district_1",
    "special_district_2",
    "work_type",
    "permit_status",
    "filing_status",
    "permit_type",
    "permit_sequence",
    "permit_subtype",
    "oil_gas",
    "site_fill",
    "self_cert",
    "council_district",
    "census_tract",
    "bbl",
    "nta_name",
    "owner_s_business_type",
    "non_profit",
]
PERMIT_DATES = ["filing_date", "issuance_date", "expiration_date", "job_start_date"]
PERMIT_DOUBLES = ["latitude", "longitude"]
# Personal data: NEVER copied to silver (names, phones, licences, home addresses of people).
PERMIT_PII = [
    "permittee_s_first_name",
    "permittee_s_last_name",
    "permittee_s_business_name",
    "permittee_s_phone",
    "permittee_s_license",
    "permittee_s_license_type",
    "permittee_s_other_title",
    "hic_license",
    "act_as_superintendent",
    "site_safety_mgr_s_first_name",
    "site_safety_mgr_s_last_name",
    "site_safety_mgr_business_name",
    "superintendent_first_last_name",
    "superintendent_business_name",
    "owner_s_business_name",
    "owner_s_first_name",
    "owner_s_last_name",
    "owner_s_house",
    "owner_s_house_street_name",
    "owner_s_house_city",
    "owner_s_house_state",
    "owner_s_house_zip_code",
]

# ---- 311 JSON fields read once with from_json (the street address is deliberately NOT in this list)
J311_FIELDS = [
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "location_type",
    "incident_zip",
    "city",
    "borough",
    "status",
    "open_data_channel_type",
    "latitude",
    "longitude",
]

# silver table of each source
SILVER_TABLE = {
    "permits": "permits",
    "311": "nyc311",
    "citibike": "citibike_trips",
    "tlc": "tlc_trips",
}

# ---- the silver run log (state/silver_run_log). Types are explicit because Spark cannot guess the
# type of a column whose value is None.
LOG_FIELDS = [
    ("env", "string"),
    ("table", "string"),
    ("month", "string"),
    ("rows_in", "long"),
    ("rows_out", "long"),
    ("rows_quarantined", "long"),
    ("rows_duplicates", "long"),
    ("status", "string"),
    ("message", "string"),
    ("started_at", "timestamp"),
    ("finished_at", "timestamp"),
]


def log_tuple(record):
    """One run-log row as a tuple in LOG_FIELDS order. None is allowed for any value."""
    names = [name for name, _ in LOG_FIELDS]
    extra, missing = set(record) - set(names), set(names) - set(record)
    if extra or missing:
        raise ValueError(
            f"run log record: unexpected {sorted(extra)}, missing {sorted(missing)}"
        )
    return tuple(
        str(record[n]) if kind == "string" and record[n] is not None else record[n]
        for n, kind in LOG_FIELDS
    )


# ---- dates --------------------------------------------------------------------------------------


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


def month_units(start, end):
    """(label, first day, last day) for every month of the window: the BATCHES that run in parallel."""
    return [(m, *window_for_month(m, start, end)) for m in months_in_window(start, end)]


def window_predicate(lo, hi):
    """SQL for bronze rows of a day window. It names the partition column (_month) so Delta only
    opens the months it needs."""
    months = months_in_window(lo, hi)
    if len(months) == 1:
        part = f"_month = '{months[0]}'"
    else:
        part = f"_month >= '{months[0]}' AND _month <= '{months[-1]}'"
    return f"{part} AND _day >= DATE'{lo}' AND _day <= DATE'{hi}'"


def month_predicate(month):
    return f"_month = '{month}'"


def present(candidates, available):
    """The candidate column names that exist, in order. Used to read old and new column names."""
    have = set(available)
    return [c for c in candidates if c in have]


def permit_batches(start, end, grain):
    """The (label, first day, last day) pieces the permits merge runs on.

    window -> one merge for the whole window (fast for history: every permit appears once)
    month  -> one merge per month
    day    -> one merge per day, in date order (the CDC demo: a later change must come after an earlier one)
    """
    if grain == "window":
        return [("window", start, end)]
    if grain == "month":
        return month_units(start, end)
    if grain == "day":
        out, cur = [], start
        while cur <= end:
            out.append((cur.isoformat(), cur, cur))
            cur += timedelta(days=1)
        return out
    raise ValueError(f"grain must be window, month or day, got {grain!r}")
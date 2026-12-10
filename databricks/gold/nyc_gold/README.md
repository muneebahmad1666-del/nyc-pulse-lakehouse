# nyc_gold: the gold layer (dbt, fact constellation)

Reads `<catalog>.silver.*`, writes `<catalog>.gold.*` (catalog = `dev` or `prod`). Runs on a Databricks SQL warehouse
(serverless is fine). Needs dbt-core 1.10.5 or newer and dbt-databricks.

## The schema: a fact constellation

Several fact tables share the same dimensions ("conformed" dimensions), so facts can be compared through them.

```
                         dim_date  (conformed: every fact)
                        /   |   |   \
   dim_zone ---- fact_tlc_trips_daily   fact_citibike_trips_daily ---- dim_station
      |                                                  
 dim_borough  (conformed: 311, permits, taxis through dim_zone)
      |   \
      |    fact_311_requests_daily ---- dim_complaint_type
      |
      fact_permits ---- dim_permit_type
                        (filing, issuance, expiration: three roles of dim_date)

 dim_service --- fact_tlc_trips_daily          mart_borough_daily_activity = drill-across of
                                               311 + permits + taxis on dim_date x dim_borough
```

| Fact | Grain | Measures |
|---|---|---|
| `fact_tlc_trips_daily` (incremental) | day x service x pickup zone | trips, trips_with_duration, total_duration_minutes |
| `fact_citibike_trips_daily` (incremental) | day x start station x rider type x bike type | trips, total_duration_seconds |
| `fact_311_requests_daily` | day created x borough x complaint type | requests, closed_requests, total_resolution_hours |
| `fact_permits` | one row per permit (current state) | permit_count, days_to_issue |

| Mart | Grain | What it answers |
|---|---|---|
| `mart_borough_daily_activity` | day x borough | 311, permits and taxis side by side (drill-across on `dim_date` x `dim_borough`) |
| `mart_311_resolution_by_borough_month` | month x borough | requests, closed rate, average hours to close |
| `mart_permit_pipeline_month` | month x borough | permits filed, deleted, issued and average days to issue |
| `mart_citibike_station_month` | month x start station | trips, member vs casual, busiest stations (`trips_rank_in_month`) |
| `mart_city_monthly_summary` | month (city) | every source side by side, one row per month |

The monthly marts leave out rows with no date (they have no month); the reconciliation test accounts for that.

Every dimension has an **Unknown member (-1)**, so a missing value never drops a fact row.
Citi Bike has no borough in silver, so it is not part of the borough mart.

## Where the data lives

Gold tables are external Delta tables in your bucket, in the same layout as bronze and silver:
`s3://<bucket>/<env>/tables/gold/<table>` (set by `+location_root` in `dbt_project.yml`; the bucket comes from the
`NYC_BUCKET` variable and defaults to your bucket). The Unity Catalog name is `<env>.gold.<table>`. The Unity Catalog
external location that covers your bucket must also cover `.../tables/gold`. The tiny `taxi_zone_lookup` seed stays a
managed table.

## Run

1. `cp profiles.yml.example ~/.dbt/profiles.yml` and set `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`.
2. Put the TLC "Taxi Zone Lookup Table" CSV in `seeds/taxi_zone_lookup.csv` (it ships empty: until you do, every
   zone has the Unknown borough and the taxi trips land in the Unknown borough of the mart).
3. `dbt deps` then `dbt build --target dev` (seeds, models and tests, in order).
4. A new month of data: `dbt build --target prod --vars '{from_month: 2026-09}'`.
   `dbt build --full-refresh` rebuilds the incremental facts from scratch.
5. From Airflow: the `nyc_gold` DAG (`nyc_gold_dag.py`) runs the same commands.

## Documentation

Every model and every column has a description (shared ones live in `models/docs.md`, and the project overview page
is the `__overview__` block there). The lineage graph colours dimensions blue, facts orange and the mart green.

* With a warehouse connection: `dbt docs generate --target dev` then `dbt docs serve` (this also fills in column
  types from the real tables).
* Without one: `docs_site/` is a ready static copy built with `--empty-catalog` (lineage, descriptions and tests, but
  no column types). Open it with `python3 -m http.server --directory docs_site 8080` and go to
  http://localhost:8080 (opening index.html straight from disk will not load the data).

## Tests (138: 132 generic, 6 singular)

- **Keys:** every dimension key is `unique` and `not_null`.
- **Foreign keys:** every fact key has a `relationships` test to its dimension (role-playing dates included).
- **Grain:** `unique_combination_of_columns` on every fact.
- **Values:** accepted values (boroughs, services, rider type) and ranges (counts above 0, durations not negative).
- **Reconciliation (singular tests):** gold must equal silver, month by month for the incremental facts
  (`reconcile_from_month`, default 2025-01, so the test does not scan all the years each time); the mart must lose
  nothing from the facts it combines.
- `days_to_issue` below 0 only warns: it is a problem of the source data, not of the model.

### dbt_expectations (30 tests, all tagged `expectations`)

Extra rules from the `metaplane/dbt_expectations` package: row counts (`dim_borough` has exactly 6 rows, `dim_service`
5), value ranges and sets, `year_month` must look like `2025-11`, trips must be at least the trips that have a
duration, plausible coordinates, and so on. Eight of them only **warn** (coordinates, zone ids, permit statuses,
days to issue), because the source data can legitimately have a few odd values.

* Run only these: `dbt test --select tag:expectations`
* Run everything except them: `dbt test --exclude tag:expectations`
* A model's tests all live in that model's YAML (dbt does not allow two YAML entries for one model), which is why
  they are tagged instead of kept in a separate file.
* The package's own supported-adapters file lists Spark as *experimental* and does not list Databricks. The 30 tests
  were compiled by dbt to Spark SQL and run on Spark 3.5 with data that should pass and with data that should fail,
  but not on a Databricks warehouse, so check the first `dbt test --select tag:expectations` run there.

The SQL logic is also tested without a warehouse: `test_nyc_gold_models.py` builds every model on a local Spark
session with fake silver tables, checks the numbers by hand, and (when `dbt deps` has been run and dbt-spark is
installed) runs the compiled dbt_expectations SQL too.

## Assumptions to check against your silver tables

- `silver.permits` has `job_type`, `permit_type`, `permit_subtype`, `work_type`, `borough`, `permit_status`,
  `filing_date`, `issuance_date`, `expiration_date`, `is_deleted`, `latitude`, `longitude` (they come from the
  PERMIT_TEXT and PERMIT_DATES lists, but only if bronze had them). If one is missing, the first `dbt build` fails on
  `fact_permits` or `dim_permit_type` and names the column.
- `incremental_strategy='replace_where'` needs a recent dbt-databricks and Delta tables.
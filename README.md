# nyc-pulse-lakehouse

A Databricks lakehouse built on four real NYC data sources, with different shapes and different ways of being
extracted: **DOB building permits** (a Postgres table with change data capture), **311 service requests** (a paged REST
API), **Citi Bike trips** (zip files) and **TLC taxi trips** (Parquet files). The data covers **February 2019 to
October 2026** and flows through bronze, quality gates, silver and a dbt gold layer, as external Delta tables on S3,
governed by Unity Catalog and orchestrated by Airflow.

> This README documents the **NYC pipeline**: extract, bronze, quality gates, silver and the dbt gold layer.

## Contents

[Architecture](#architecture) · [Data sources](#data-sources) · [What gets built](#what-gets-built) ·
[Key numbers](#key-numbers) · [Screenshots](#screenshots) · [How to run it](#how-to-run-it) · [Testing](#testing) ·
[dbt docs and logs](#dbt-docs-and-logs) · [Repository layout](#repository-layout) · [Lessons learned](#lessons-learned) ·
[Known limitations](#known-limitations)

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        PG[("DOB permits: Postgres in Docker")]
        API["311: NYC Open Data API"]
        CB["Citi Bike: zip files"]
        TLC["TLC: Parquet files"]
    end
    LAM["AWS Lambda extractors: 311, Citi Bike, TLC"]
    PX["Airflow task: permits extractor and change simulation"]
    API --> LAM
    CB --> LAM
    TLC --> LAM
    PG --> PX
    LAM --> RAW[("S3 raw/: files by day or month, plus manifests")]
    PX --> RAW
    RAW --> BR[("Bronze: Delta, all text, nothing cleaned")]
    BR --> G1{{"Quality gate 1: bronze checks and manifest reconciliation"}}
    G1 --> SI[("Silver: clean, typed, deduplicated, masked, plus quarantine tables")]
    SI --> G2{{"Quality gate 2: strict checks on silver"}}
    SI --> GO[("Gold: dbt star schemas, fact constellation")]
    GO --> DT{{"dbt tests: keys, foreign keys, grain, dbt_expectations, reconciliation with silver"}}
    AF["Airflow: nyc_extract, nyc_bronze, nyc_silver and nyc_gold DAGs"] -.-> LAM
    AF -.-> PX
    AF -.-> BR
    AF -.-> G1
    AF -.-> SI
    AF -.-> G2
    AF -.-> GO
    DB["Databricks classic compute"] -.-> BR
    DB -.-> SI
    UC["Unity Catalog: external tables on S3"] -.-> BR
    UC -.-> SI
    UC -.-> GO
```

Everything is stored in one S3 bucket. The raw files live under `raw/`, and the tables are external Delta tables in
`s3://<bucket>/<env>/tables/{bronze,silver,gold}/<table>`, with `<env>` = `dev` (a small test, November 2025) or `prod`
(all the data). Run logs and quality results are Delta tables in `<env>/state/`.

## Screenshots

> GitHub has no real tabs, so each group below is a collapsible section. The image files are in `docs/images/`; the
> list of file names and what each one shows is in [`docs/images/README.md`](docs/images/README.md).

<details>
<summary><b>Orchestration (Airflow)</b></summary>

<img src="images/airflow-dags.png" alt="Airflow DAG list" width="800">
<img src="images/airflow-trigger-form.png" alt="Airflow trigger form" width="800">
<img src="images/airflow-extract-run.png" alt="A nyc_extract run" width="800">
<img src="images/airflow-bronze-run.png" alt="A nyc_bronze run" width="800">
<img src="images/airflow-silver-run.png" alt="A nyc_silver run" width="800">
<img src="images/airflow-gold-run.png" alt="A nyc_gold run" width="800">

</details>

<details>
<summary><b>Extract and bronze</b></summary>

<img src="images/s3-raw-layout.png" alt="S3 raw folder layout and manifests" width="800">
<img src="images/bronze-run-log.png" alt="Bronze run log" width="800">

</details>

<details>
<summary><b>Compute and storage (Databricks, S3, Unity Catalog)</b></summary>

<img src="images/databricks-job-run.png" alt="Databricks job run" width="800">
<img src="images/s3-bucket-layout.png" alt="S3 bucket layout" width="800">
<img src="images/unity-catalog-tables.png" alt="Unity Catalog tables" width="800">

</details>

<details>
<summary><b>Data quality</b></summary>

<img src="images/quality-results.png" alt="Quality gate results" width="800">
<img src="images/silver-run-log.png" alt="Silver run log" width="800">

</details>

<details>
<summary><b>Gold and dbt docs</b></summary>

<img src="images/dbt-lineage.png" alt="dbt lineage graph" width="800">
<img src="images/dbt-docs-model.png" alt="dbt docs model page" width="800">
<img src="images/dbt-build-log.png" alt="dbt build log" width="800">
<img src="images/gold-sample-query.png" alt="A gold query" width="800">

</details>

<details>
<summary><b>Testing</b></summary>

<img src="images/pytest-results.png" alt="pytest results" width="800">

</details>

## Data sources

| Source | What it is | How it is extracted | What lands in `raw/` |
|---|---|---|---|
| **DOB permits** | NYC Open Data *DOB Permit Issuance* (`ipu4-2q9a`), about 4.0 million rows | Loaded once into a Postgres container, then extracted by day of `updated_at` by an Airflow task | `permits/day=YYYY-MM-DD/permits.csv.gz` |
| **311 requests** | NYC Open Data SODA API, two datasets: `76ig-c548` (2010 to 2019) and `erm2-nwe9` (2020 to now) | One Lambda call per day, paged with `$limit` and `$offset` | `nyc311/day=YYYY-MM-DD/requests.jsonl.gz` |
| **Citi Bike trips** | Public `tripdata` S3 bucket: yearly zips for 2013 to 2023, monthly zips from 2024 | One Lambda call per month; the month's CSV files are split into day files by ride start time | `citibike/day=YYYY-MM-DD/<source file>.csv.gz`, plus `citibike/_rejected/` |
| **TLC trips** | Monthly Parquet files for yellow, green, FHV and FHVHV | One Lambda call per month; files are streamed into S3 untouched | `tlc/<service>/month=YYYY-MM/<file>.parquet` |

The window is **2019-02 to 2026-10**: February 2019 is the first month in which every source exists (FHVHV starts then).
The source files add up to about **115 GB compressed** (TLC and Citi Bike, measured from the file sizes).

## What gets built

| Layer | Tables | How |
|---|---|---|
| **Raw** | day or month files and a "done" manifest per unit | Lambda extractors and an Airflow permits task (`extract/`, DAG `nyc_extract`) |
| **Bronze** | `permits_changes_raw`, `nyc311_raw`, `citibike_trips_raw`, `citibike_rejected_raw`, `tlc_<service>_raw` | PySpark job `nyc_ingest.py` (DAG `nyc_bronze`) |
| **Silver** | `permits`, `nyc311`, `citibike_trips`, `tlc_trips` and a `_quarantine` table for each | PySpark job `nyc_silver.py` |
| **Gold** | 7 dimensions, 4 facts, 5 marts | dbt project `databricks/gold/nyc_gold` |

### Extract: raw files and manifests

The extractors only copy data. They do not clean it, so everything wrong with the sources is still visible in `raw/`.

- **One unit of work per call.** A Lambda call extracts one day (311) or one month (Citi Bike, TLC). The 311 task makes
  one call for every real day of the month (28 to 31), five at a time.
- **Manifest last, re-runs safe.** Each unit writes a small JSON "done" note only when nothing failed. It records the row
  count and, for files that are not published, the status `missing`. A unit that already has a note is skipped, and
  every write goes to the same key, so repeating a unit never duplicates data. A failed unit has no note, so the
  final `verify_manifests` task of the DAG fails and lists what is missing.
- **Two zones, two code versions.** Zone `test` writes to `raw/test/` and runs the newest Lambda code (alias `dev`).
  Zone `raw` writes the real data and runs the code you promoted (alias `prod`). A tiny test can never touch the
  real folder.
- **311.** NYC split the dataset (2010 to 2019 and 2020 onwards), so the day decides which dataset is queried. A day with zero rows
  is treated as a failure: 311 has thousands of requests a day, so an empty day means a wrong dataset or an API problem.
- **Citi Bike.** The layout changed over the years: 2019 yearly zips hold one CSV per month, 2020 holds one zip per
  month, and from 2024 the files are monthly zips. The older files use `starttime`, the newer ones `started_at`. Rows
  whose date cannot be read, or lies more than a month outside the file, go to `citibike/_rejected/` with a reason
  and are counted in the manifest.
- **TLC.** TLC publishes a month about two months late, so the newest months are recorded as `missing`, which is not
  an error. Files can contain rides from other months, which silver quarantines.
- **Permits (the database source).** The permits table is loaded into Postgres with `updated_at`, `deleted_at` and an
  `id`, and the extractor selects by `updated_at`. The real dataset has no change feed, so from **2025-11** an
  Airflow step simulates daily changes (500 status changes and 20 soft deletes a day) before each month is extracted.
  This gives the silver `MERGE` something to do. The simulated changes are random and are **not real permit events**.

### Bronze: the data as received, in Delta

`databricks/bronze/ingest/nyc_ingest.py` reads the raw files for a date window and writes external Delta tables. It
changes nothing about the values.

- **All text, nothing dropped.** Every column is a string. Only column names are cleaned so that Delta accepts them
  (`start station id` becomes `start_station_id`).
- **Four extra columns:** `_source_file`, `_day`, `_month` (the partition) and `_ingested_at`.
- **Each source in the way that suits it:** 311 is stored as the raw JSON text (`raw_json`), because two datasets with
  different columns feed it. Citi Bike files are read in groups that came from the same source CSV, because the header
  changed, and then united by column name. TLC columns are cast to text, because the same column has different types in
  different years. Rejected Citi Bike rows have their own table.
- **Idempotent.** A run replaces exactly the rows of its window (Delta `replaceWhere`), so a window can be repeated.
- **A dry run** (`--dry-run`) lists the files and counts, and writes nothing.
- **Run log.** `<env>/state/bronze_run_log` records the files, the rows and a status (`OK`, `NO_FILES` or `FAILED`) for
  every source and month.
- **Orchestration.** The `nyc_bronze` DAG cuts a window into chunks (usually one per year) and starts one Databricks run
  per chunk. Inside a run the job goes month by month. The dev cluster has one worker; prod autoscales between two and
  four workers by default, capped by `NYC_MAX_WORKERS` (`m5d.xlarge`, spot workers with an on-demand driver, Databricks
  Runtime 15.4 LTS). The cluster stops when the run ends.

November 2025 on `dev` (one worker), with the 14 minutes and 27 seconds the run took:

| Table | Rows |
|---|---|
| `nyc311_raw` | 304,905 |
| `citibike_trips_raw` | 3,416,092 |
| `tlc_yellow_raw` | 4,181,444 |
| `tlc_green_raw` | 46,912 |
| `tlc_fhv_raw` | 2,278,604 |
| `tlc_fhvhv_raw` | 20,818,240 |
| `permits_changes_raw` | 16,161 (about 15,600 of them are simulated changes) |

For the months that were compared by hand (2019-02 to 2019-04), the bronze row counts of permits and Citi Bike equal the
row counts in the extractor's manifests exactly. Quality gate 1 repeats this comparison for every month.

### Silver: clean, validate, protect

- **Cleansing and standardisation:** trimmed text, one date format, real types, one Citi Bike schema for the old and new
  column names, one borough spelling.
- **Validation:** bad rows go to `<table>_quarantine` with a reason. Nothing is dropped silently.
- **Deduplication:** latest version per permit, one row per 311 request and per Citi Bike trip.
- **CDC merge:** permit changes are merged into a current-state table. A change older than the stored row is ignored, so
  replays and out-of-order batches cannot corrupt the data.
- **Masking:** names, phones and home addresses never reach silver. The permittee licence becomes a salted hash and 311
  coordinates are rounded.
- **Batches and micro-batches:** months of 311, Citi Bike and TLC are independent batches and run in parallel
  (`--parallel`). Permits run as one MERGE per window or month (`--mode batch`), or as Structured Streaming micro-batches
  with `foreachBatch` (`--mode stream`).
- **Speed:** bronze is read once per unit of work, cached, and counted in a single aggregation. 311 JSON is parsed once
  with `from_json`, Citi Bike deduplicates with `dropDuplicates`, and the job tunes AQE, optimized writes and auto-compact.

### Quality gates

Two gates run on the same Databricks run as the silver job: gate 1 (bronze, tolerant rates, plus row counts against the
extractor's manifests) and gate 2 (silver, strict). A failed check stops the next step. Every result is appended to
`state/quality_results`. The default **native** engine evaluates all rules of a table in one Spark aggregation. The
**PyDeequ** engine is still available with `--engine deequ`.

### Gold: a fact constellation

Four facts share conformed dimensions, so they can be compared through them. Every dimension has an **Unknown member
(-1)**, and a date outside the calendar becomes the Unknown date, so no fact key can ever be orphaned.

| Fact | Grain |
|---|---|
| `fact_tlc_trips_daily` (incremental) | day x service x pickup zone |
| `fact_citibike_trips_daily` (incremental) | day x start station x rider type x bike type |
| `fact_311_requests_daily` | day created x borough x complaint type |
| `fact_permits` | one row per permit (current state), three role-playing dates |

Dimensions: `dim_date`, `dim_borough`, `dim_service`, `dim_zone`, `dim_station`, `dim_complaint_type`,
`dim_permit_type`. Marts: `mart_borough_daily_activity` (drill-across of 311, permits and taxis),
`mart_311_resolution_by_borough_month`, `mart_permit_pipeline_month`, `mart_citibike_station_month`,
`mart_city_monthly_summary`.

**139 dbt tests:** keys, foreign keys, grain, ranges, 30 `dbt_expectations` tests, and reconciliation tests that check
gold against silver. Details are in [`databricks/gold/nyc_gold/README.md`](databricks/gold/nyc_gold/README.md).

## Key numbers

| | |
|---|---|
| Source files (TLC and Citi Bike) | about 115 GB compressed |
| Raw coverage | 93 months (2019-02 to 2026-10), 2,830 daily 311 files |
| Bronze, dev month (2025-11, one worker) | 14 min 27 s, about 31 million rows |
| Bronze, prod | about 10 minutes a month (2019: 8.6 to 13.9 minutes, driver plus 2 to 4 workers) |
| TLC silver, 2019 | about 30 million rows a month; 11 months processed |
| Silver time per month | 208 to 585 seconds, average 435 (classic cluster, driver plus 2 workers) |
| Quarantined rows | 358 to 712 a month in most of 2019 (about 0.001 to 0.002%); one month, 2019-11, had 9,610 |
| Gold build | 16 models, 1 seed, 138 tests at the time: 124 seconds |
| Latest gold run | `PASS=151 WARN=5 ERROR=0 SKIP=0 TOTAL=156` |


## How to run it

| Guide | What it covers |
|---|---|
| [`docs/setup.md`](docs/setup.md) | Docker image with dbt, compose volume, `.env`, Git, first run |
| [`docs/runbook.md`](docs/runbook.md) | the exact trigger forms for dev and prod, all years, and how to check each run |
| [`docs/dbt-docs-and-logs.md`](docs/dbt-docs-and-logs.md) | viewing the dbt docs site, dbt logs, and the run history |

The order, from the Airflow UI:

1. **`nyc_extract`**: try zone `test` with one small month first, then zone `raw`, one year at a time, with
   `simulate_from` = `2025-11` so that only the last twelve months get simulated permit changes. Months before the
   simulation must be extracted first.
2. **`nyc_bronze`**: dev for November 2025, then prod in yearly chunks.
3. **`nyc_silver`**: bronze to silver with the quality gates.
4. **`nyc_gold`**: dbt.

Always start with `dry_run` on, run dev before prod, and never run two of the DAGs at the same time: they share your
AWS vCPU quota. Extraction needs the Lambda deployed (`extract/deploy_nyc_lambda.sh`, then `promote` for zone `raw`).

## Testing

```bash
pip install pytest pyspark jinja2 pyyaml
pytest -q
```

The tests need no Databricks, Airflow or warehouse:

- **Extract:** the Lambda runs against a fake S3 and fake web servers (311 paging, Citi Bike zips including a zip inside
  a zip, TLC files that are not published). The DAG helpers are plain Python.
- **Bronze:** the helpers are plain Python, and the month loop runs in dry-run mode with a fake Spark and a fake file
  listing.
- **Silver and quality:** the transformations run on a small local Spark session, the loops run with a fake Spark.
- **Airflow planning:** the run specifications and dbt commands are plain Python and tested as such.
- **Gold SQL:** every dbt model and test is rendered and run on local Spark against small fake silver tables, with the
  expected numbers worked out by hand. When dbt and its packages are installed, the compiled `dbt_expectations` SQL runs
  too, including a check that broken data is caught.

## dbt docs and logs

- **Docs site:** a static copy lives in `databricks/gold/nyc_gold/docs_site/`. Open it locally with
  `python3 -m http.server --directory databricks/gold/nyc_gold/docs_site 8080`, or publish it with the GitHub Pages
  workflow in `.github/workflows/dbt-docs.yml`.
- **Logs and run history:** see [`docs/dbt-docs-and-logs.md`](docs/dbt-docs-and-logs.md) and
  [`docs/dbt-run-log.md`](docs/dbt-run-log.md).

## Repository layout

```
nyc-pulse-lakehouse/
├── airflow/
│   ├── dags/        nyc_extract_dag.py, nyc_bronze_dag.py, nyc_silver_dag.py, nyc_gold_dag.py
│   ├── src/         nyc_extract_lib.py, extract_permits_month.py (permits extractor and change simulation),
│   │                planning helpers: nyc_bronze_plan.py, nyc_silver_plan.py, nyc_gold_plan.py
│   ├── tests/       tests of the planning helpers
│   └── Dockerfile, docker-compose.yaml, requirements.txt
├── extract/         the Lambda extractor: lambda_nyc.py, deploy_nyc_lambda.sh, invoke_nyc.py and its tests
├── databricks/
│   ├── bronze/
│   │   ├── ingest/         nyc_ingest.py, nyc_lib.py, 00_setup_unity_catalog.sql
│   │   └── test/           tests of the bronze job
│   ├── silver/transform/   nyc_silver.py, nyc_silver_lib.py
│   ├── quality/            nyc_quality.py, nyc_quality_lib.py
│   └── gold/nyc_gold/      the dbt project: models, tests, macros, seeds, docs_site
├── scripts/                dbt_run_summary.py: turns dbt's run_results.json into a run-history row
├── tests/                  tests of the Databricks code
└── docs/                   setup, runbook, dbt docs and logs, screenshots
```

## Lessons learned

Real problems met while building this, and what fixed them:

- **311 is two datasets.** NYC has split it, and the first extraction of 2019 wrote 334 "done" notes with
  no data, because the old code only knew the newer dataset. The Lambda now picks the dataset by year, and a day with zero
  rows is a failure. The wrong notes were deleted and 2019 was extracted again.
- **Citi Bike changes shape.** The 2020 yearly zip holds one zip per month, so the code that looked for CSV files found
  none. The extractor now opens a zip inside a zip, and every file name is matched by month.
- **Two date formats in one column.** The permits data mixes `MM/DD/YYYY` and `YYYY-MM-DD`. A first parser read only
  one of them and turned 88,551 valid dates into nulls. A check of the null counts found it, and both formats are now read.
- **The run log crashed the first real bronze run.** Spark cannot guess the type of a column whose value is `None`
  (`CANNOT_DETERMINE_TYPE`), which happens when a source has no files for a month. The run log now has an explicit schema.
- **A lost network connection does not stop Databricks.** The Airflow task failed while the Databricks run carried on.
  The run's state is checked before anything is started again, and the DAG now retries its status calls for several
  minutes.
- **Extraction order matters for the simulated changes.** Changes move a permit to a later month, so every month before
  the simulation must be extracted first.
- **A shared job cluster is not allowed in the Databricks `runs/submit` API.** Each task now names its own compute: an
  existing cluster or its own `new_cluster`.
- **AWS vCPU quota (16).** A driver plus up to four workers did not fit. Worker autoscaling is now capped
  (`NYC_MAX_WORKERS`).
- **Dates outside the calendar.** The first gold run failed 4 foreign-key tests: permits carry dates decades old, outside
  the 2019 to 2027 `dim_date`. The calendar is now 1980 to 2035, a date outside it becomes the Unknown date, and a warning
  test shows how many permits that affects.
- **Managed versus external tables.** dbt first created managed tables, which hid gold from the bucket. After adding
  `location_root`, Databricks refused to move the existing tables (`DELTA_TABLE_LOCATION_MISMATCH`): the old schema had
  to be dropped and rebuilt.
- **No internet from the Airflow container.** `dbt deps` failed to download packages, so the DAG has an `install_deps`
  switch and the packages are installed once on the host.

## Known limitations

- **Permit changes after 2025-11 are simulated.** The real dataset has no change feed, so the changes exist to show
  change data capture and the silver `MERGE`. They are random, so do not draw conclusions from them (for example from
  permit status in those months).
- **Only the legacy permit system is covered.** The *DOB Permit Issuance* dataset comes from the older BIS system, so
  the number of permits per month falls in recent years.
- **There is no live JSON log source.** A Citi Bike station feed (GBFS) was left out, so 311 is the only JSON source, and
  it is an API, not a log.
- **It is not terabyte scale.** The NYC sources add up to about 115 GB compressed, and the project makes no claim beyond
  what was measured.
- **Gaps in the sources are real.** Citi Bike has no rides on 2021-02-02 (most likely a storm closure), and TLC data for
  September 2026 (FHV) and October 2026 was not yet published, so it was not in bronze when silver was last run.
- The taxi zone lookup (`seeds/taxi_zone_lookup.csv`) must be filled from the TLC file, otherwise taxi trips are in the
  Unknown borough.
- Citi Bike has no borough in silver, so it is not part of the borough marts.
- PyDeequ needs a classic, single-user cluster; the native quality engine has no such limit.
- `dbt_expectations` lists Spark as experimental and does not list Databricks.

## License

See [LICENSE](LICENSE).
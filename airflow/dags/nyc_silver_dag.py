"""
## nyc_silver: bronze -> quality gate 1 -> silver -> quality gate 2 (runs on Databricks)

Trigger it by hand (Trigger DAG w/ config) and fill in the form:

| field | meaning |
|---|---|
| env | `dev` (small test) or `prod` (the full data) |
| start, end | first and last DAY to process |
| sources | which of permits, 311, citibike, tlc |
| chunk | how the window is cut into Databricks runs: `all`, `year`, `quarter`, `month` |
| mode | permits only: `batch` = one MERGE per grain, `stream` = Structured Streaming micro-batches |
| grain | permits, batch mode only: `window` = one merge for the whole window (fast, for history), `month`, or `day` |
| parallel | months of 311 / Citi Bike / TLC (and gate checks) processed at the same time inside one run |
| with_quality | run the quality gates before and after silver |
| quality_engine | `native` = one Spark aggregation per table (fast, no library), `deequ` = PyDeequ |
| optimize | OPTIMIZE + ZORDER the silver tables at the end of the run |
| warn_only | record failed checks but do not stop |
| dry_run | `true` only counts the bronze rows (no quality tasks, nothing is written) |

Each chunk is ONE Databricks run with three tasks: gate1 -> silver -> gate2. If a gate fails, the next task
does not run. With NYC_CLUSTER_ID set, all three tasks use that existing cluster; without it each task starts
its own cluster (the runs/submit API has no shared job cluster).

Permits in batch mode must be merged in date order, so grain month or day needs chunk `all`.
Stream mode and grain `window` have no such limit. The usual prod order is:
  1. sources permits, 2019-02-01..2025-10-31, grain window
  2. sources permits, 2025-11-01..2026-10-31, mode stream   (the CDC period, micro-batches)
  3. sources 311, citibike, tlc, 2019-02-01..2026-10-31, chunk year, parallel 6, optimize on

Needs the `databricks_default` Airflow connection. Optional .env: NYC_GIT_URL, NYC_GIT_BRANCH,
NYC_SILVER_PATH, NYC_QUALITY_PATH, NYC_PII_SALT, DATABRICKS_RUN_AS_USER, NYC_RUNTIME_ENGINE (PHOTON), NYC_CLUSTER_ID, NYC_MAX_WORKERS (cap the autoscaling).
Files: this goes in ./dags; nyc_silver_plan.py goes in ./src.
"""

import os
from datetime import datetime

try:
    from airflow.sdk import Param, dag, task  # Airflow 3
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task
    from airflow.models.param import Param

import nyc_bronze_plan as bronze_plan
import nyc_silver_plan as plan_lib
from airflow.providers.databricks.operators.databricks import (
    DatabricksSubmitRunOperator,
)

BUCKET = os.environ.get("BUCKET", "tb-scale-lakehouse-852824353987-us-east-1-an")
GIT_URL = os.environ.get("NYC_GIT_URL", "https://github.com/muneebahmad1666-del/tb-scale-lakehouse")
GIT_BRANCH = os.environ.get("NYC_GIT_BRANCH", "main")
SILVER_FILE = os.environ.get("NYC_SILVER_PATH", "databricks/silver/transform/nyc_silver.py")
QUALITY_FILE = os.environ.get("NYC_QUALITY_PATH", "databricks/quality/nyc_quality.py")
PII_SALT = os.environ.get("NYC_PII_SALT")  # shown in the Databricks run page: use a project-only value
RUN_AS_USER = os.environ.get("DATABRICKS_RUN_AS_USER")
RUNTIME_ENGINE = os.environ.get("NYC_RUNTIME_ENGINE")  # "PHOTON" when the node type supports it
CLUSTER_ID = os.environ.get("NYC_CLUSTER_ID")  # an existing cluster for all tasks (optional)
MAX_WORKERS = int(os.environ["NYC_MAX_WORKERS"]) if os.environ.get("NYC_MAX_WORKERS") else None  # vCPU quota guard


@dag(
    dag_id="nyc_silver",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "env": Param("dev", type="string", enum=["dev", "prod"], description="dev = small test, prod = full data"),
        "start": Param("2025-11-01", type="string", description="First day, like 2025-11-01"),
        "end": Param("2025-11-30", type="string", description="Last day, like 2025-11-30"),
        "sources": Param(
            list(bronze_plan.SOURCES),
            type="array",
            items={"type": "string", "enum": list(bronze_plan.SOURCES)},
            description="Sources",
        ),
        "chunk": Param("all", type="string", enum=list(bronze_plan.CHUNKS), description="Runs per window"),
        "mode": Param(
            "batch", type="string", enum=list(plan_lib.MODES), description="Permits: batch merge or stream micro-batches"
        ),
        "grain": Param(
            "day", type="string", enum=list(plan_lib.GRAINS), description="Permits batch mode: merge grain"
        ),
        "parallel": Param(
            4, type="integer", minimum=1, maximum=plan_lib.MAX_PARALLEL, description="Months processed at the same time"
        ),
        "with_quality": Param(True, type="boolean", description="Run the quality gates"),
        "quality_engine": Param(
            "native", type="string", enum=list(plan_lib.ENGINES), description="native = fast, deequ = PyDeequ"
        ),
        "optimize": Param(False, type="boolean", description="OPTIMIZE + ZORDER silver at the end"),
        "warn_only": Param(False, type="boolean", description="Record failed checks without stopping"),
        "dry_run": Param(True, type="boolean", description="true = only count rows, write nothing"),
    },
    doc_md=__doc__,
    tags=["nyc", "silver", "quality", "databricks"],
)
def nyc_silver():
    @task
    def plan(params=None):
        """Checks the form and returns one run specification per chunk."""
        p = plan_lib.validate_params(params)
        specs = []
        for lo, hi in bronze_plan.make_chunks(p["start"], p["end"], p["chunk"]):
            specs.append(
                plan_lib.build_silver_run_spec(
                    env=p["env"],
                    start=lo,
                    end=hi,
                    sources=p["sources"],
                    grain=p["grain"],
                    dry_run=p["dry_run"],
                    with_quality=p["with_quality"],
                    warn_only=p["warn_only"],
                    bucket=BUCKET,
                    git_url=GIT_URL,
                    git_branch=GIT_BRANCH,
                    silver_file=SILVER_FILE,
                    quality_file=QUALITY_FILE,
                    raw_prefix=p["raw_prefix"],
                    pii_salt=PII_SALT,
                    run_as_user=RUN_AS_USER,
                    mode=p["mode"],
                    parallel=p["parallel"],
                    quality_engine=p["quality_engine"],
                    optimize=p["optimize"],
                    runtime_engine=RUNTIME_ENGINE,
                    existing_cluster_id=CLUSTER_ID,
                    max_workers=MAX_WORKERS,
                )
            )
        return specs

    DatabricksSubmitRunOperator.partial(
        task_id="run_silver",
        databricks_conn_id="databricks_default",
        polling_period_seconds=60,
        databricks_retry_limit=20,  # a short network drop must not fail the task
        databricks_retry_delay=30,
        max_active_tis_per_dagrun=1,  # one chunk at a time: one cluster, one bill
        retries=0,  # fix a failed chunk first, then trigger again (re-running is safe)
    ).expand(json=plan())


nyc_silver()
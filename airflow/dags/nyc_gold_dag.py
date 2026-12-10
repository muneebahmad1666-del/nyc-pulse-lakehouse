"""
## nyc_gold: silver -> gold with dbt (fact constellation) on a Databricks SQL warehouse

Trigger it by hand (Trigger DAG w/ config) and fill in the form:

| field | meaning |
|---|---|
| env | `dev` (catalog dev) or `prod` (catalog prod): reads <catalog>.silver, writes <catalog>.gold |
| from_month | incremental facts (TLC, Citi Bike) are rebuilt from this month on, like `2026-09`. Empty = every month |
| reconcile_from_month | the silver-vs-gold reconciliation tests look at months from here. Empty = project default |
| select | optional dbt selection, like `tag:fact`, `fact_permits+`, `mart_borough_daily_activity` |
| threads | models built at the same time |
| run_tests | `true` = `dbt build` (models AND tests, a failed test stops what depends on it), `false` = `dbt run` |
| full_refresh | rebuild the incremental facts from scratch |
| install_deps | `true` = run `dbt deps` first (downloads the dbt packages, needs internet from the container); `false` = use the packages already in `dbt_packages` |
| dry_run | `true` = only `dbt deps` + `dbt parse` (checks the project, touches no data) |

The first real run (or any run after a new silver year): leave from_month empty, or use `full_refresh`.
After that, a new month of data only needs from_month = that month.

Needs dbt-core 1.10.5 or newer with dbt-databricks in the Airflow image, and these environment variables:
DATABRICKS_HOST, DATABRICKS_HTTP_PATH (a SQL warehouse), DATABRICKS_TOKEN.
Optional: NYC_DBT_PROJECT_DIR (default /opt/airflow/dbt/nyc_gold), DBT_PROFILES_DIR (default: the project dir,
where profiles.yml must be),
DBT_BIN (default dbt).
Files: this goes in ./dags; nyc_gold_plan.py goes in ./src; the dbt project is the nyc_gold/ folder.
"""

import os
from datetime import datetime

try:
    from airflow.sdk import Param, dag, task  # Airflow 3
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task
    from airflow.models.param import Param

import nyc_gold_plan as plan_lib

PROJECT_DIR = os.environ.get("NYC_DBT_PROJECT_DIR", "/opt/airflow/dbt/nyc_gold")
PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", PROJECT_DIR)  # the folder that holds profiles.yml
DBT_BIN = os.environ.get("DBT_BIN", "dbt")


@dag(
    dag_id="nyc_gold",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "env": Param("dev", type="string", enum=list(plan_lib.ENVS), description="dev = catalog dev, prod = catalog prod"),
        "from_month": Param("", type=["string", "null"], description="Rebuild incremental facts from this month, like 2026-09"),
        "reconcile_from_month": Param("", type=["string", "null"], description="Reconciliation tests start here, like 2025-01"),
        "select": Param("", type=["string", "null"], description="Optional dbt selection, like tag:fact"),
        "threads": Param(4, type="integer", minimum=1, maximum=plan_lib.MAX_THREADS, description="Models built at once"),
        "run_tests": Param(True, type="boolean", description="true = dbt build (models + tests), false = dbt run"),
        "full_refresh": Param(False, type="boolean", description="Rebuild the incremental facts from scratch"),
        "install_deps": Param(True, type="boolean", description="Run dbt deps first (needs internet); false = packages already installed"),
        "dry_run": Param(True, type="boolean", description="true = only dbt deps + parse, touch no data"),
    },
    doc_md=__doc__,
    tags=["nyc", "gold", "dbt"],
)
def nyc_gold():
    @task.bash(append_env=True)
    def run_dbt(params=None):
        """Checks the form and returns the shell line that runs dbt."""
        p = plan_lib.validate_params(params)
        return plan_lib.shell_command(plan_lib.build_commands(p, PROJECT_DIR, DBT_BIN, PROFILES_DIR))

    run_dbt()


nyc_gold()
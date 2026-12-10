"""Planning helpers for the nyc_gold Airflow DAG (dbt). Plain Python, no Airflow imports, easy to test.

Put this file in ./src next to nyc_silver_plan.py. It checks the trigger form and builds the dbt commands.
"""

import json
import re
import shlex

ENVS = ("dev", "prod")
MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
SELECTOR = re.compile(r"^[A-Za-z0-9_:.+*/@,-]+$")  # dbt selectors such as fact_permits+, tag:fact, path:models/marts
MAX_THREADS = 16


def validate_params(params):
    """Check the DAG's trigger form. Returns a clean dict."""
    env = params.get("env")
    if env not in ENVS:
        raise ValueError(f"env must be one of {ENVS}, got {env!r}")
    out = {"env": env}
    for key in ("from_month", "reconcile_from_month"):
        value = params.get(key) or None
        if value is not None and not MONTH.match(value):
            raise ValueError(f"{key} must look like 2025-11, got {value!r}")
        out[key] = value
    threads = int(params.get("threads", 4))
    if not 1 <= threads <= MAX_THREADS:
        raise ValueError(f"threads must be between 1 and {MAX_THREADS}, got {threads}")
    select = (params.get("select") or "").split()
    for token in select:
        if not SELECTOR.match(token):
            raise ValueError(f"not a valid dbt selector: {token!r}")
    out.update(
        threads=threads,
        select=select,
        full_refresh=bool(params.get("full_refresh", False)),
        install_deps=bool(params.get("install_deps", True)),
        run_tests=bool(params.get("run_tests", True)),
        dry_run=bool(params.get("dry_run", True)),
    )
    return out


def dbt_vars(p):
    """The --vars of a run: only what the form set, the project defaults cover the rest."""
    return {k: p[k] for k in ("from_month", "reconcile_from_month") if p.get(k)}


def build_commands(p, project_dir, dbt="dbt", profiles_dir=None):
    """The dbt commands of one run, as argument lists.

    dry run -> deps + parse (checks the project, touches no data)
    build   -> deps + `dbt build`: seeds, models AND their tests in dependency order, so a failed test stops
               everything that depends on that model
    no tests-> deps + `dbt run` (models only)
    `dbt deps` downloads the packages from the internet; with install_deps off it is left out (the packages must
    already be in the project's dbt_packages folder).
    """
    profiles_dir = profiles_dir or project_dir  # the folder that holds profiles.yml
    where = ["--project-dir", project_dir, "--profiles-dir", profiles_dir]
    deps = [[dbt, "deps", *where]] if p["install_deps"] else []
    if p["dry_run"]:
        return [*deps, [dbt, "parse", *where, "--target", p["env"]]]
    cmd = [dbt, "build" if p["run_tests"] else "run", *where, "--target", p["env"], "--threads", str(p["threads"])]
    if p["select"]:
        cmd += ["--select", *p["select"]]
    variables = dbt_vars(p)
    if variables:
        cmd += ["--vars", json.dumps(variables)]
    if p["full_refresh"]:
        cmd.append("--full-refresh")
    return [*deps, cmd]


def shell_command(commands):
    """One shell line: the commands run in order and the first failure stops the rest."""
    return " && ".join(shlex.join(c) for c in commands)
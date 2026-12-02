"""Planning helpers for the nyc_silver Airflow DAG. Plain Python, no Airflow imports, easy to test.

Put this file in ./src next to nyc_bronze_plan.py (it reuses its cluster presets and chunking).
"""

import copy

import nyc_bronze_plan as bp

GRAINS = ("window", "month", "day")
MODES = ("batch", "stream")  # permits: one merge per grain, or Structured Streaming micro-batches
ENGINES = ("native", "deequ")  # quality engine: one Spark aggregation per table, or PyDeequ
MAX_PARALLEL = 16

# Cluster settings that make the silver and quality tasks fast. "auto" shuffle partitions and Photon are
# Databricks features; AQE lets Spark merge small partitions and split skewed ones by itself.
SILVER_SPARK_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.shuffle.partitions": "auto",
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.autoCompact.enabled": "true",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",  # cheaper MERGE and replaceWhere
    "spark.databricks.delta.schema.autoMerge.enabled": "true",
}
# The Deequ library and PyDeequ are only installed when the quality engine is "deequ". The coordinate must
# match the cluster's Spark version (Databricks Runtime 15.4 uses Spark 3.5).
QUALITY_LIBRARIES = [
    {"maven": {"coordinates": "com.amazon.deequ:deequ:2.0.7-spark-3.5"}},
    {"pypi": {"package": "pydeequ==1.4.0"}},
]


def validate_params(params):
    """Check the DAG's trigger form. Returns a clean dict."""
    base = bp.validate_params({**params, "dry_run": params.get("dry_run", True)})
    grain = params.get("grain", "month")
    if grain not in GRAINS:
        raise ValueError(f"grain must be one of {GRAINS}, got {grain!r}")
    mode = params.get("mode", "batch")
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    engine = params.get("quality_engine", "native")
    if engine not in ENGINES:
        raise ValueError(f"quality_engine must be one of {ENGINES}, got {engine!r}")
    parallel = int(params.get("parallel", 4))
    if not 1 <= parallel <= MAX_PARALLEL:
        raise ValueError(f"parallel must be between 1 and {MAX_PARALLEL}, got {parallel}")
    if "permits" in base["sources"] and base["chunk"] != "all" and grain != "window" and mode == "batch":
        # a later change must be merged after an earlier one, and separate chunks do not guarantee the order
        # (stream mode does not need this: its MERGE ignores a change older than the stored row)
        raise ValueError("permits changes must be merged in date order: use chunk 'all' with grain month or day")
    return {
        **base,
        "grain": grain,
        "mode": mode,
        "parallel": parallel,
        "quality_engine": engine,
        "optimize": bool(params.get("optimize", False)),
        "with_quality": bool(params.get("with_quality", True)),
        "warn_only": bool(params.get("warn_only", False)),
    }


def _python_task(key, python_file, parameters, compute, libraries=None, depends_on=None):
    """`compute` is {"existing_cluster_id": ...} or {"new_cluster": {...}}. The runs/submit API does not accept
    a shared job cluster (job_clusters + job_cluster_key), so every task names its own compute."""
    task = {
        "task_key": key,
        "spark_python_task": {"python_file": python_file, "source": "GIT", "parameters": parameters},
        **copy.deepcopy(compute),
    }
    if libraries:
        task["libraries"] = libraries
    if depends_on:
        task["depends_on"] = [{"task_key": k} for k in depends_on]
    return task


def build_silver_run_spec(
    *,
    env,
    start,
    end,
    sources,
    grain,
    dry_run,
    with_quality,
    warn_only,
    bucket,
    git_url,
    git_branch,
    silver_file,
    quality_file,
    raw_prefix="raw",
    pii_salt=None,
    run_as_user=None,
    mode="batch",
    parallel=4,
    quality_engine="native",
    optimize=False,
    runtime_engine=None,
    existing_cluster_id=None,
    max_workers=None,
):
    """One Databricks run for one window: gate 1 -> silver -> gate 2.

    Compute: with existing_cluster_id all the tasks run on that one cluster (no start-up per task, and its
    settings are yours: put the Spark conf of SILVER_SPARK_CONF in it). Without it every task starts its own
    new_cluster from the env preset (three start-ups per chunk), because runs/submit has no shared job cluster.
    max_workers caps the autoscaling of that new_cluster so driver + workers stay under your AWS vCPU limit.

    A task that fails stops the ones after it, so bad bronze data never reaches silver, and bad silver
    data never reaches gold. A dry run only counts rows (no quality tasks).
    """
    window = [
        "--env", env,
        "--start", start.isoformat(),
        "--end", end.isoformat(),
        "--sources", ",".join(sources),
        "--bucket", bucket,
    ]
    silver_args = [*window, "--grain", grain, "--mode", mode, "--parallel", str(parallel)]
    if pii_salt:
        silver_args += ["--salt", pii_salt]
    if optimize and not dry_run:
        silver_args.append("--optimize")
    if dry_run:
        silver_args.append("--dry-run")
    quality_args = [
        *window, "--raw-prefix", raw_prefix, "--engine", quality_engine, "--parallel", str(parallel),
    ] + (["--warn-only"] if warn_only else [])
    libraries = QUALITY_LIBRARIES if quality_engine == "deequ" else None

    cluster = dict(bp.CLUSTERS[env])  # a copy: the presets of the bronze DAG must not change
    cluster["spark_conf"] = {**cluster.get("spark_conf", {}), **SILVER_SPARK_CONF}
    if quality_engine == "deequ":
        cluster["spark_env_vars"] = {**cluster.get("spark_env_vars", {}), "SPARK_VERSION": "3.5"}  # PyDeequ reads this
    if max_workers:  # keep driver + workers inside the AWS vCPU quota (m5d.xlarge = 4 vCPU per node)
        cluster.pop("num_workers", None)
        cluster.pop("autoscale", None)
        if max_workers == 1:
            cluster["num_workers"] = 1
        else:
            cluster["autoscale"] = {"min_workers": 1, "max_workers": max_workers}
    if runtime_engine:  # "PHOTON" (vectorised engine) when the node type supports it
        cluster["runtime_engine"] = runtime_engine
    if run_as_user:
        cluster["single_user_name"] = run_as_user
    compute = {"existing_cluster_id": existing_cluster_id} if existing_cluster_id else {"new_cluster": cluster}

    use_quality = with_quality and not dry_run
    tasks = []
    if use_quality:
        tasks.append(_python_task("gate1", quality_file, ["--gate", "1", *quality_args], compute, libraries))
    tasks.append(
        _python_task("silver", silver_file, silver_args, compute, depends_on=["gate1"] if use_quality else None)
    )
    if use_quality:
        tasks.append(
            _python_task(
                "gate2", quality_file, ["--gate", "2", *quality_args], compute, libraries, depends_on=["silver"]
            )
        )

    return {
        "run_name": f"nyc-silver {env} {start}..{end}" + (" (dry run)" if dry_run else ""),
        "timeout_seconds": bp.TIMEOUT_SECONDS[env],
        "git_source": {"git_url": git_url, "git_provider": "gitHub", "git_branch": git_branch},
        "tasks": tasks,
    }
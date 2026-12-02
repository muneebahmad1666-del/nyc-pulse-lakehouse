"""Tests for nyc_silver_plan.py (plain Python, no Airflow, no Databricks).

Run:  pip install pytest && pytest -q test_nyc_silver_plan.py
"""

from datetime import date

import nyc_bronze_plan as bronze_plan
import nyc_silver_plan as plan
import pytest


def spec(**kw):
    base = dict(
        env="dev", start=date(2025, 11, 1), end=date(2025, 11, 30), sources=["311", "permits"], grain="day",
        dry_run=False, with_quality=True, warn_only=False, bucket="b", git_url="https://github.com/x/y",
        git_branch="main", silver_file="databricks/silver/transform/nyc_silver.py",
        quality_file="databricks/quality/nyc_quality.py",
    )
    base.update(kw)
    return plan.build_silver_run_spec(**base)


def tasks_by_key(s):
    return {t["task_key"]: t for t in s["tasks"]}


def cluster(s):
    return s["tasks"][0]["new_cluster"]


def test_a_chunk_is_gate1_then_silver_then_gate2():
    s = spec()
    t = tasks_by_key(s)
    assert [x["task_key"] for x in s["tasks"]] == ["gate1", "silver", "gate2"]
    assert "depends_on" not in t["gate1"]
    assert t["silver"]["depends_on"] == [{"task_key": "gate1"}]  # bad bronze data cannot reach silver
    assert t["gate2"]["depends_on"] == [{"task_key": "silver"}]  # bad silver data cannot reach gold


def test_no_shared_job_cluster_because_runs_submit_rejects_it():
    s = spec()
    assert "job_clusters" not in s
    assert all("job_cluster_key" not in x and "new_cluster" in x for x in s["tasks"])  # each task names its compute
    assert "job_cluster_key" not in str(s)


def test_an_existing_cluster_is_shared_by_all_the_tasks():
    s = spec(existing_cluster_id="0101-123456-abcd")
    assert [x["existing_cluster_id"] for x in s["tasks"]] == ["0101-123456-abcd"] * 3
    assert not any("new_cluster" in x for x in s["tasks"])
    assert [x["task_key"] for x in s["tasks"]] == ["gate1", "silver", "gate2"]


def test_the_default_quality_engine_needs_no_library_and_no_special_cluster():
    s = spec()
    t = tasks_by_key(s)
    assert "libraries" not in t["silver"] and "libraries" not in t["gate1"] and "libraries" not in t["gate2"]
    assert "spark_env_vars" not in cluster(s)
    assert t["gate1"]["spark_python_task"]["parameters"][t["gate1"]["spark_python_task"]["parameters"].index("--engine") + 1] == "native"


def test_only_the_deequ_engine_gets_the_pydeequ_libraries_and_spark_version():
    s = spec(quality_engine="deequ")
    t = tasks_by_key(s)
    assert "libraries" not in t["silver"]
    assert t["gate1"]["libraries"] == plan.QUALITY_LIBRARIES == t["gate2"]["libraries"]
    assert any("deequ" in lib.get("maven", {}).get("coordinates", "") for lib in plan.QUALITY_LIBRARIES)
    assert cluster(s)["spark_env_vars"]["SPARK_VERSION"] == "3.5"


def test_the_cluster_gets_the_speed_settings_and_optional_photon():
    c = cluster(spec())
    assert c["spark_conf"]["spark.sql.adaptive.enabled"] == "true"
    assert c["spark_conf"]["spark.sql.shuffle.partitions"] == "auto"
    assert c["spark_conf"]["spark.databricks.delta.optimizeWrite.enabled"] == "true"
    assert "runtime_engine" not in c
    assert cluster(spec(runtime_engine="PHOTON"))["runtime_engine"] == "PHOTON"


def test_dry_run_is_silver_only_and_counts_rows():
    s = spec(dry_run=True, optimize=True)
    assert [x["task_key"] for x in s["tasks"]] == ["silver"]
    params = s["tasks"][0]["spark_python_task"]["parameters"]
    assert "--dry-run" in params and "--optimize" not in params  # nothing to optimize after a dry run
    assert s["run_name"].endswith("(dry run)")


def test_with_quality_off_leaves_only_silver():
    assert [x["task_key"] for x in spec(with_quality=False)["tasks"]] == ["silver"]


def test_arguments_reach_the_right_scripts():
    t = tasks_by_key(spec(grain="month", warn_only=True, pii_salt="s3cret", mode="stream", parallel=6, optimize=True))
    silver = t["silver"]["spark_python_task"]["parameters"]
    assert silver[silver.index("--grain") + 1] == "month" and silver[silver.index("--salt") + 1] == "s3cret"
    assert silver[silver.index("--mode") + 1] == "stream" and silver[silver.index("--parallel") + 1] == "6"
    assert "--optimize" in silver
    gate = t["gate1"]["spark_python_task"]["parameters"]
    assert gate[gate.index("--gate") + 1] == "1" and "--warn-only" in gate and "--salt" not in gate
    assert gate[gate.index("--parallel") + 1] == "6" and "--mode" not in gate
    assert t["gate2"]["spark_python_task"]["parameters"][1] == "2"
    assert t["gate1"]["spark_python_task"]["python_file"].endswith("nyc_quality.py")


def test_cluster_presets_are_not_changed_by_building_a_spec():
    spec(run_as_user="me@example.com", quality_engine="deequ", runtime_engine="PHOTON")
    for key in ("spark_conf", "spark_env_vars", "single_user_name", "runtime_engine"):
        assert key not in bronze_plan.CLUSTERS["dev"]


def test_permits_changes_cannot_be_split_into_chunks_unless_the_merge_is_one_window():
    base = {"env": "prod", "start": "2025-11-01", "end": "2026-10-31", "sources": ["permits"], "grain": "day"}
    with pytest.raises(ValueError, match="date order"):
        plan.validate_params({**base, "chunk": "year"})
    assert plan.validate_params({**base, "chunk": "all"})["grain"] == "day"
    assert plan.validate_params({**base, "chunk": "year", "grain": "window"})["chunk"] == "year"
    # stream mode: the MERGE ignores older changes, so chunks are safe
    assert plan.validate_params({**base, "chunk": "year", "mode": "stream"})["mode"] == "stream"
    # the other sources may be cut into years freely
    assert plan.validate_params({**base, "sources": ["311", "citibike"], "chunk": "year"})["chunk"] == "year"


@pytest.mark.parametrize(
    "bad",
    [
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "grain": "week"},
        {"env": "dev", "start": "2025-12-01", "end": "2025-11-30"},
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "sources": ["gdelt"]},
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "mode": "micro"},
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "quality_engine": "magic"},
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "parallel": 0},
        {"env": "dev", "start": "2025-11-01", "end": "2025-11-30", "parallel": 99},
    ],
)
def test_bad_forms_are_rejected(bad):
    with pytest.raises(ValueError):
        plan.validate_params(bad)


def test_defaults_are_the_safe_ones():
    p = plan.validate_params({"env": "dev", "start": "2025-11-01", "end": "2025-11-30"})
    assert p["dry_run"] is True and p["with_quality"] is True and p["warn_only"] is False
    assert (p["mode"], p["parallel"], p["quality_engine"], p["optimize"]) == ("batch", 4, "native", False)


def test_max_workers_caps_the_cluster_so_it_fits_the_vcpu_quota():
    c = cluster(spec(max_workers=2))
    assert c["autoscale"] == {"min_workers": 1, "max_workers": 2} and "num_workers" not in c
    one = cluster(spec(max_workers=1))
    assert one["num_workers"] == 1 and "autoscale" not in one
    assert "autoscale" not in str(bronze_plan.CLUSTERS)  # the preset itself is untouched
    # driver + max workers, 4 vCPU each (m5d.xlarge), must stay under a limit of 16
    assert (1 + c["autoscale"]["max_workers"]) * 4 <= 16
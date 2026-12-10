"""Tests for nyc_gold_plan.py (plain Python, no Airflow, no dbt).

Run:  pip install pytest && pytest -q test_nyc_gold_plan.py
"""

import json

import nyc_gold_plan as plan
import pytest

FORM = {"env": "dev", "dry_run": False}


def commands(**kw):
    return plan.build_commands(plan.validate_params({**FORM, **kw}), "/proj")


def test_defaults_are_the_safe_ones():
    p = plan.validate_params({"env": "dev"})
    assert p["dry_run"] is True and p["run_tests"] is True and p["full_refresh"] is False
    assert p["threads"] == 4 and p["select"] == [] and p["from_month"] is None and p["install_deps"] is True


def test_a_dry_run_only_parses_the_project():
    deps, parse = plan.build_commands(plan.validate_params({"env": "prod"}), "/proj")
    assert deps[:2] == ["dbt", "deps"] and parse[:2] == ["dbt", "parse"]
    assert "--select" not in parse and "build" not in parse and "run" not in parse  # touches no data


def test_a_real_run_is_dbt_build_so_tests_gate_the_models_after_them():
    deps, build = commands()
    assert deps[1] == "deps" and build[1] == "build"
    assert build[build.index("--target") + 1] == "dev" and build[build.index("--project-dir") + 1] == "/proj"
    assert "--full-refresh" not in build and "--vars" not in build and "--select" not in build


def test_without_tests_it_is_dbt_run():
    assert commands(run_tests=False)[1][1] == "run"


def test_the_incremental_window_and_reconciliation_window_travel_as_vars():
    build = commands(from_month="2026-09", reconcile_from_month="2026-01")[1]
    assert json.loads(build[build.index("--vars") + 1]) == {"from_month": "2026-09", "reconcile_from_month": "2026-01"}
    only_one = commands(from_month="2026-09")[1]
    assert json.loads(only_one[only_one.index("--vars") + 1]) == {"from_month": "2026-09"}


def test_select_threads_and_full_refresh_are_passed_on():
    build = commands(select="tag:fact fact_permits+", threads=8, full_refresh=True)[1]
    assert build[build.index("--select") + 1:build.index("--select") + 3] == ["tag:fact", "fact_permits+"]
    assert build[build.index("--threads") + 1] == "8" and build[-1] == "--full-refresh"


def test_profiles_are_looked_for_in_the_project_folder_unless_told_otherwise():
    deps, build = commands()
    assert deps[deps.index("--profiles-dir") + 1] == "/proj" and build[build.index("--profiles-dir") + 1] == "/proj"
    other = plan.build_commands(plan.validate_params({**FORM}), "/proj", profiles_dir="/secrets")
    assert all(c[c.index("--profiles-dir") + 1] == "/secrets" for c in other)


def test_install_deps_off_leaves_out_dbt_deps_and_keeps_the_rest():
    only_build = commands(install_deps=False)
    assert len(only_build) == 1 and only_build[0][1] == "build"  # no `dbt deps`: nothing is downloaded
    only_parse = plan.build_commands(plan.validate_params({"env": "dev", "install_deps": False}), "/proj")
    assert len(only_parse) == 1 and only_parse[0][1] == "parse"
    assert "deps" not in plan.shell_command(only_build)


def test_the_shell_line_stops_at_the_first_failure_and_quotes_everything():
    line = plan.shell_command(commands(from_month="2026-09"))
    assert line.count(" && ") == 1 and line.startswith("dbt deps")
    assert "'{\"from_month\": \"2026-09\"}'" in line  # the JSON is one quoted argument


@pytest.mark.parametrize(
    "bad",
    [
        {"env": "test"},
        {"env": "dev", "from_month": "2026-13"},
        {"env": "dev", "from_month": "2026-9"},
        {"env": "dev", "reconcile_from_month": "last year"},
        {"env": "dev", "threads": 0},
        {"env": "dev", "threads": 99},
        {"env": "dev", "select": "fact_permits; rm -rf /"},
        {"env": "dev", "select": "$(whoami)"},
    ],
)
def test_bad_forms_are_rejected(bad):
    with pytest.raises(ValueError):
        plan.validate_params(bad)
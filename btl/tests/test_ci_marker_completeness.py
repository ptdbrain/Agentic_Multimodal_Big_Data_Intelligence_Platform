"""Ensure every test belongs to a declared pytest marker gate and lint/CI configs have no blind spots."""

from pathlib import Path
import subprocess
import sys
import tomllib
import yaml
import pytest

pytestmark = pytest.mark.unit

BTl_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = BTl_ROOT.parent


def test_every_collected_test_belongs_to_a_declared_gate():
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-m",
            "not unit and not spark and not integration and not airflow and not live and not docker",
        ],
        cwd=BTl_ROOT,
        capture_output=True,
        text=True,
    )
    # Exit code 5 in pytest means 0 items selected/collected, which is required here.
    collected = [line.strip() for line in result.stdout.splitlines() if "::" in line]
    assert result.returncode == 5 and not collected, (
        f"Unmarked tests are skipped by all Makefile and CI gates: {collected[:15]}"
    )


def test_ruff_config_does_not_exclude_storage_python_sources():
    config = tomllib.loads((BTl_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    excludes = set(config.get("tool", {}).get("ruff", {}).get("exclude", []))
    assert "storage" not in excludes, "pyproject.toml must not exclude btl/storage/*.py source modules from Ruff"
    assert "storage/datalake" in excludes


def test_ci_workflow_runs_all_integration_tests_and_validates_dataset_alerts():
    workflow_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    raw = workflow_path.read_text(encoding="utf-8")
    workflow = yaml.safe_load(raw)

    lint_steps = "\n".join(step.get("run", "") for step in workflow["jobs"]["lint"]["steps"])
    assert "datasets-alerts.yml" in lint_steps, "CI lint job must validate monitoring/datasets-alerts.yml with promtool"

    int_steps = "\n".join(step.get("run", "") for step in workflow["jobs"]["integration-tests"]["steps"])
    assert "apache2-utils" in int_steps, "CI integration job must install apache2-utils (htpasswd) so gateway tests do not skip"
    assert "pytest tests/integration tests/test_api_live.py" not in int_steps, (
        "CI integration job must not restrict pytest paths and skip top-level integration tests (e.g. test_e2e.py)"
    )
    assert '-m "integration and not airflow and not live"' in int_steps

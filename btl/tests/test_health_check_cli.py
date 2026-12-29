"""Regression tests for scripts/health_check.py CLI exit codes when Spark or Kafka fails."""

from pathlib import Path
import subprocess
import sys
import pytest

pytestmark = pytest.mark.unit

BTL_ROOT = Path(__file__).resolve().parents[1]


def test_health_check_cli_exits_nonzero_when_spark_check_fails():
    code = (
        "import runpy, sys\n"
        "import scripts.health_check as hc\n"
        "hc.check_kafka = lambda strict=False: True\n"
        "hc.check_minio = lambda strict=False: True\n"
        "hc.check_postgres = lambda strict=False: True\n"
        "hc.check_spark = lambda: False\n"
        "sys.argv = ['health_check.py']\n"
        "sys.exit(hc.main([]) if hasattr(hc, 'main') else 0)\n"
    )
    res = subprocess.run([sys.executable, "-c", code], cwd=BTL_ROOT, capture_output=True, text=True)
    assert not res.stderr, f"Unexpected stderr: {res.stderr}"
    assert res.returncode == 1, f"health_check CLI must exit 1 when Spark check fails, got {res.returncode}"


def test_health_check_cli_exits_nonzero_when_kafka_fails_in_integration_mode():
    code = (
        "import os, sys\n"
        "os.environ['RUNTIME_MODE'] = 'integration'\n"
        "from config.settings import settings\n"
        "settings.set_runtime_mode('integration')\n"
        "import scripts.health_check as hc\n"
        "hc.check_kafka = lambda strict=False: False\n"
        "hc.check_minio = lambda strict=False: True\n"
        "hc.check_postgres = lambda strict=False: True\n"
        "hc.check_spark = lambda: True\n"
        "sys.exit(hc.main([]) if hasattr(hc, 'main') else 0)\n"
    )
    res = subprocess.run([sys.executable, "-c", code], cwd=BTL_ROOT, capture_output=True, text=True)
    assert not res.stderr, f"Unexpected stderr: {res.stderr}"
    assert res.returncode == 1, f"health_check CLI must exit 1 when Kafka fails in integration mode, got {res.returncode}"

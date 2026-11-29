"""The CI workflow must be accepted by GitHub: an invalid file runs no job at all."""
from pathlib import Path
import re

import pytest
import yaml

pytestmark = pytest.mark.unit

WORKFLOW = yaml.safe_load((Path(__file__).resolve().parents[2] / '.github/workflows/ci.yml').read_text())
# https://docs.github.com/actions/reference/contexts-reference#context-availability
ALLOWED = {'workflow': {'github', 'secrets', 'inputs', 'vars'},
           'job': {'github', 'needs', 'strategy', 'matrix', 'vars', 'secrets', 'inputs'}}


def contexts(env):
    expressions = re.findall(r'\$\{\{(.*?)\}\}', ' '.join(str(value) for value in (env or {}).values()))
    return {name for text in expressions for name in re.findall(r'\b([a-z]+)\.', text)}


def test_workflow_env_uses_only_contexts_available_there():
    assert contexts(WORKFLOW.get('env')) <= ALLOWED['workflow']


@pytest.mark.parametrize('job', sorted(WORKFLOW['jobs']))
def test_job_env_uses_only_contexts_available_there(job):
    assert contexts(WORKFLOW['jobs'][job].get('env')) <= ALLOWED['job']


def test_airflow_evidence_is_still_written_where_the_upload_step_reads_it():
    steps = WORKFLOW['jobs']['airflow-tests']['steps']
    run = next(step['run'] for step in steps if 'test_airflow_execution.py' in step.get('run', ''))
    assert '--junitxml="$RUNNER_TEMP/sentinel-airflow.xml"' in run
    upload = next(step for step in steps if step.get('uses', '').startswith('actions/upload-artifact'))
    assert upload['with']['path'] == '${{ runner.temp }}/sentinel-airflow.xml'


def test_working_branches_run_ci_before_they_reach_main():
    branches = WORKFLOW[True]['push']['branches']  # YAML 1.1 reads the key `on` as true
    assert {'main', 'feat/**', 'fix/**', 'refactor/**'} <= set(branches)


def test_synthetic_ci_runs_have_an_identity_key():
    assert len(WORKFLOW['env']['PII_HASH_KEY']) >= 32

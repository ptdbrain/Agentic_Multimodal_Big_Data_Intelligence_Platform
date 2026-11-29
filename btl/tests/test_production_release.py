import json
from pathlib import Path
import subprocess

import pytest

from operations.production_release import ReleaseError, promote

pytestmark = pytest.mark.unit
PREVIOUS = 'sha256:' + '1' * 64
CANDIDATE = 'sha256:' + '2' * 64
COMMIT = '7' * 40


def exercise(tmp_path: Path, *, fail=0, revision=COMMIT, no_previous=False):
    override = tmp_path / 'dashboard-release.json'
    installed = []

    def docker(*args):
        if args[:3] == ('image', 'inspect', CANDIDATE):
            return json.dumps([{'Id': CANDIDATE, 'Config': {'Labels': {'org.opencontainers.image.revision': revision}}}])
        if args[-3:] == ('ps', '-q', 'dashboard'):
            return '' if no_previous else 'dashboard-container'
        if args[:2] == ('inspect', 'dashboard-container'):
            return json.dumps([{'Image': installed[-1] if installed else PREVIOUS, 'State': {'Health': {'Status': 'healthy'}}}])
        if 'up' in args:
            installed.append(json.loads(override.read_text())['services']['dashboard']['image'])
            if len(installed) <= fail:
                raise subprocess.CalledProcessError(1, args)
            return ''
        raise AssertionError(args)

    def run():
        return promote(('compose', '-p', 'staging', '-f', 'compose.yml'), override, CANDIDATE, COMMIT, 15, docker=docker)

    return override, installed, run


def test_release_persists_an_immutable_image_after_health_gate(tmp_path):
    override, installed, run = exercise(tmp_path)
    receipt = run()
    assert receipt.previous_image == PREVIOUS
    assert receipt.current_image == CANDIDATE and installed == [CANDIDATE]
    assert json.loads(override.read_text())['services']['dashboard']['image'] == CANDIDATE


def test_failed_candidate_restores_persistent_override_and_restarts_previous_image(tmp_path):
    override, installed, run = exercise(tmp_path, fail=1)
    with pytest.raises(ReleaseError, match='previous dashboard restored'):
        run()
    assert installed == [CANDIDATE, PREVIOUS]
    assert json.loads(override.read_text())['services']['dashboard']['image'] == PREVIOUS


def test_failed_rollback_is_surfaced_and_leaves_recovery_override(tmp_path):
    override, installed, run = exercise(tmp_path, fail=2)
    with pytest.raises(ReleaseError, match='rollback failed'):
        run()
    assert installed == [CANDIDATE, PREVIOUS]
    assert json.loads(override.read_text())['services']['dashboard']['image'] == PREVIOUS


@pytest.mark.parametrize('settings', [{'revision': None}, {'no_previous': True}])
def test_missing_release_evidence_or_baseline_causes_no_changes(tmp_path, settings):
    override, installed, run = exercise(tmp_path, **settings)
    with pytest.raises(ReleaseError):
        run()
    assert not installed and not override.exists()

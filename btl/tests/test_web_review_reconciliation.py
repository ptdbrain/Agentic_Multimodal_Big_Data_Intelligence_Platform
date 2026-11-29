"""The dry run must prove legacy IDs from the original Bronze payloads."""
import hashlib
import json

import pytest

from ingestion.identity import make_web_review_id
from scripts.reconcile_web_review_ids import reconcile, remap_bronze

pytestmark = pytest.mark.unit


def bronze(pseudonym='anon_0123456789abcdef', **overrides):
    date = '2026-11-01T08:00:00+07:00'
    fingerprint = json.dumps(['p', pseudonym, 'Observed review', date, '4'], ensure_ascii=False, sort_keys=True)
    return {'event_id': 'evt_persisted_in_bronze', 'payload': {
        'source': 'web_crawler', 'review_id': 'web_rv_' + hashlib.sha256(fingerprint.encode()).hexdigest()[:24],
        'product_id': 'p', 'review_text': 'Observed review', 'review_date': date,
        'rating_raw': '4', 'rating': 4.0, 'user_id': pseudonym, **overrides,
    }}


def test_reconciliation_is_idempotent_and_keeps_the_original_event_reference():
    event = bronze()
    old = event['payload']['review_id']
    new = make_web_review_id('p', 'Observed review', '2026-11-01T01:00:00Z', 4)
    source_id = bronze(review_id='source-assigned')
    report = reconcile([event, source_id], [old, 'source-assigned'])
    assert report['mappings'] == {old: new}
    assert not report['blockers']
    rows = remap_bronze([event, source_id], report)
    assert rows[0]['payload']['review_id'] == new
    assert rows[0]['event_id'] == event['event_id']
    assert event['payload']['review_id'] == old
    assert rows[1] == source_id
    assert remap_bronze(rows, report) == rows


def test_missing_original_and_ambiguous_matches_block_the_rewrite():
    a, b = bronze(), bronze(pseudonym='anon_1111111111111111')
    unresolved = 'web_rv_' + '0' * 24
    report = reconcile([a, b], [a['payload']['review_id'], b['payload']['review_id'], unresolved])
    assert report['blockers']['missing_or_unverified'] == [unresolved]
    assert len(report['blockers']['ambiguous']) == 1
    with pytest.raises(ValueError, match='blocked'):
        remap_bronze([a, b], report)

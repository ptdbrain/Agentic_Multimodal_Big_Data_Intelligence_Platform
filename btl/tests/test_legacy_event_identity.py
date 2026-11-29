"""A flat legacy message keeps one identity in every process and an honest clock."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

from ingestion.identity import make_event_id
from kafka.consumers.raw_consumer import RawConsumer

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[1]
PRICE = {'price_id': 'pr1', 'product_id': 'p1', 'price': 100.0, 'currency': 'VND', 'source': 'mobile_app',
         'timestamp': '2026-11-01T08:00:00+07:00'}


def envelope(payload, topic='raw.prices'):
    valid, errors, result = RawConsumer.validate_message(object.__new__(RawConsumer), topic, payload)
    assert valid, errors
    return result


def id_in_new_process(seed):
    code = ('from kafka.consumers.raw_consumer import RawConsumer\n'
            f'print(RawConsumer.validate_message(object.__new__(RawConsumer), "raw.prices", {PRICE!r})[2]["event_id"])')
    run = subprocess.run([sys.executable, '-c', code], cwd=ROOT, capture_output=True, text=True, check=True,
                         env=dict(os.environ, PYTHONHASHSEED=seed, RUNTIME_MODE='test'))
    return run.stdout.split()[-1]


def test_identity_does_not_depend_on_the_process():
    assert id_in_new_process('1') == id_in_new_process('2') == envelope(PRICE)['event_id']


def test_identity_ignores_field_order_and_separates_different_content():
    assert envelope(dict(reversed(PRICE.items())))['event_id'] == envelope(PRICE)['event_id']
    assert envelope(dict(PRICE, price=101.0))['event_id'] != envelope(PRICE)['event_id']
    assert envelope(PRICE)['event_id'] == make_event_id('LEGACY', 'legacy_stream', PRICE)


@pytest.mark.parametrize('payload,expected', [
    (PRICE, '2026-11-01T01:00:00Z'),
    ({key: value for key, value in PRICE.items() if key != 'timestamp'}, None),
])
def test_event_time_is_the_observation_never_the_ingestion_clock(monkeypatch, payload, expected):
    monkeypatch.setattr('data.schemas.validator.SchemaValidator.validate_record', lambda *args: (True, []))
    assert envelope(payload)['event_time'] == expected


def test_ingestion_time_is_still_recorded():
    assert envelope(PRICE)['ingested_at']


@pytest.mark.parametrize('clock', ['not a time', '0001-01-01T00:00:00+01:00', '9999-12-31T23:59:59-01:00'])
def test_bad_observation_time_is_invalid_but_preserves_event_identity(clock):
    payload = dict(PRICE, timestamp=clock)
    consumer = object.__new__(RawConsumer)
    valid, errors, result = consumer.validate_message('raw.prices', payload)
    assert not valid and errors == ['Invalid legacy observation timestamp']
    assert result['event_time'] is None
    assert result['event_id'] == make_event_id('LEGACY', 'legacy_stream', payload)

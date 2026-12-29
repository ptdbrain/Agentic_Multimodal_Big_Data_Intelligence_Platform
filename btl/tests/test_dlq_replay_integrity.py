"""Replay must inspect actual quarantine shapes and never claim buffered delivery."""
import pandas as pd
import pytest
from config.settings import settings
from storage.storage_manager import storage
from scripts.replay_dlq import replay_dlq_messages

pytestmark = pytest.mark.unit


def review():
    return {'review_id':'r1','product_id':'p','user_id':'anon_redacted','rating':5,'review_title':'Fixture',
            'review_text':'Explicit synthetic recovery fixture','review_date':'2026-11-01T00:00:00Z'}


def test_local_replay_cannot_report_success_without_a_broker():
    storage.write_json('quarantine/fixed.json',[review()])
    with pytest.raises(ValueError,match='integration'):
        replay_dlq_messages(dry_run=False)


def test_dry_run_reads_nested_durable_dlq_and_actual_silver_parquet_quarantine():
    price = {'price_id':'pr','product_id':'p','price':10,'currency':'VND','timestamp':'2026-11-01T00:00:00Z'}
    storage.write_json('bronze/dead-letter/fixed.json',[{'source_topic':settings.kafka.topic_prices,
                       'payload':{'event_id':'e','payload':price}}])
    storage.write_parquet('silver/quarantine/reviews/part-000.parquet',pd.DataFrame([review()]))
    result = replay_dlq_messages(dry_run=True)
    assert result['inspected'] == 2
    assert result['eligible'] == 2
    assert result['replayed'] == 0
    assert result['eligible_by_topic'] == {settings.kafka.topic_prices:1,settings.kafka.topic_reviews:1}


def test_domain_invalid_timestamp_does_not_become_replay_eligible():
    storage.write_json('quarantine/bad.json',[dict(review(),review_date='unparseable')])
    result = replay_dlq_messages(dry_run=True)
    assert result['inspected'] == 1
    assert result['eligible'] == 0
    assert result['failed'] == 1


def test_integration_replay_surfaces_broker_failure_instead_of_offline_success(monkeypatch):
    from kafka.producers.stream_producer import StreamProducer
    storage.write_json('quarantine/fixed.json',[review()])
    settings.set_runtime_mode('integration')

    def offline_or_outage(self):
        if not self.enable_offline_buffer:
            raise RuntimeError('Injected broker unavailable')

    monkeypatch.setattr(StreamProducer,'_init_producer',offline_or_outage)
    with pytest.raises(RuntimeError,match='broker unavailable'):
        replay_dlq_messages(dry_run=False)


@pytest.mark.parametrize('redact,expected', [(False, 1), (True, 2)])
def test_keyless_replay_has_same_eligibility_in_dry_run_and_live(monkeypatch, redact, expected):
    monkeypatch.setenv('PII_HASH_KEY', '')
    storage.write_json('quarantine/fixed.json', [
        dict(review(), user_id='invented-raw-id'), dict(review(), review_id='r2'),
    ])
    sent = []

    class AcknowledgingProducer:
        def __init__(self, *, enable_offline_buffer):
            assert not enable_offline_buffer

        def send_message(self, **kwargs):
            sent.append(kwargs['value'])
            return None, {'status': 'DELIVERED'}

        def close(self):
            pass

    monkeypatch.setattr('scripts.replay_dlq.StreamProducer', AcknowledgingProducer)
    dry = replay_dlq_messages(dry_run=True, remove_user_id=redact)
    assert not sent
    settings.set_runtime_mode('integration')
    live = replay_dlq_messages(remove_user_id=redact)
    assert dry['eligible'] == live['eligible'] == live['replayed'] == expected
    assert dry['failure_reasons'] == live['failure_reasons'] == ({} if redact else {'identity_key_missing': 1})
    assert all(row['user_id'] == 'anon_redacted' for row in sent)


def test_integration_dlq_mirrors_to_lake_and_replays_parquet_timestamps_and_arrays(monkeypatch):
    import numpy as np
    from kafka.dlq.dead_letter import DeadLetterQueueHandler

    settings.set_runtime_mode('integration')
    kafka_sent = []
    lake_written = []

    class FakeFuture:
        def get(self, timeout=None):
            return True

    class FakeKafkaProducer:
        def send(self, topic, value=None):
            kafka_sent.append((topic, value))
            return FakeFuture()

        def flush(self):
            pass

        def close(self):
            pass

    handler = DeadLetterQueueHandler()
    handler._producer = FakeKafkaProducer()
    handler._init_attempted = True

    monkeypatch.setattr(
        storage,
        'write_bronze_json',
        lambda topic, records: lake_written.extend(records) or 'bronze/dead-letter/mirrored.json',
    )

    handler.send_to_dlq(
        error_type='SCHEMA_VALIDATION_ERROR',
        source_topic=settings.kafka.topic_reviews,
        partition=0,
        offset=7,
        payload={'payload': review()},
        errors=['bad'],
    )
    assert len(kafka_sent) == 1
    assert len(lake_written) == 1, 'Integration DLQ must also mirror to bronze/dead-letter so replay_dlq can find it'

    # Now switch back to test mode lake and verify Parquet rows containing pd.Timestamp + np.ndarray serialize cleanly
    settings.set_runtime_mode('test')
    storage.set_mode('test', base_dir=settings.storage.local_data_dir)
    df = pd.DataFrame(
        [
            dict(
                review(),
                ingested_at=pd.Timestamp('2026-11-01T01:00:00Z'),
                normalization_errors=np.array([], dtype=object),
            )
        ]
    )
    storage.write_parquet('silver/quarantine/reviews/typed.parquet', df)

    replayed_payloads = []

    class RealJsonValidatingProducer:
        def __init__(self, *, enable_offline_buffer):
            assert not enable_offline_buffer

        def send_message(self, **kwargs):
            # Must survive strict json.dumps without TypeError on Timestamp / ndarray
            import json

            json.dumps(kwargs['value'])
            replayed_payloads.append(kwargs['value'])
            return None, {'status': 'DELIVERED'}

        def close(self):
            pass

    monkeypatch.setattr('scripts.replay_dlq.StreamProducer', RealJsonValidatingProducer)
    settings.set_runtime_mode('integration')
    res = replay_dlq_messages(dry_run=False)
    assert res['replayed'] == 1
    assert isinstance(replayed_payloads[0]['ingested_at'], str)
    assert isinstance(replayed_payloads[0]['normalization_errors'], list)

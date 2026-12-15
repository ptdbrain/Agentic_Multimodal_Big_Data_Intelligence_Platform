"""One empty Kafka poll (e.g. a group rebalance after boot) must not end Stage 2 early."""
from types import SimpleNamespace

import pytest

import scripts.run_e2e_pipeline as pipeline
from config.settings import settings
from storage.storage_manager import storage

pytestmark = pytest.mark.unit

PRODUCT = {'product_id': 'p1', 'product_name': 'Observed', 'brand': 'A', 'category': 'Phone', 'price': 1,
           'currency': 'VND', 'source': 'synthetic_fixture'}
REVIEW = {'review_id': 'r1', 'product_id': 'p1', 'user_id': 'anon_redacted', 'rating': 5,
          'review_title': 'Observed', 'review_text': 'Observed text', 'review_date': '2026-11-01'}


def _fake_transport(monkeypatch, polls):
    sent = {}

    class Producer:
        def __init__(self, enable_offline_buffer=False):
            self.virtual_queue = []

        def produce_batch(self, topic, records, **_):
            sent[topic] = list(records)
            return len(records), 0.0

        def close(self):
            pass

    class Consumer:
        calls = 0

        def consume_batch_once(self, **_):
            names = polls[min(Consumer.calls, len(polls) - 1)]
            Consumer.calls += 1
            batch = dict(records_consumed=0, records_valid=0, records_dlq=0, batches_written=[],
                         batches_by_topic={}, topic_counts={}, committed_offsets={}, dlq_records=[])
            for name in names:
                topic = getattr(settings.kafka, 'topic_' + name)
                rows = sent.get(topic, [])
                path = f'bronze/{topic}/poll{Consumer.calls}.json'
                storage.write_json(path, [{'payload': row} for row in rows])
                batch['records_consumed'] += len(rows)
                batch['records_valid'] += len(rows)
                batch['batches_written'].append(path)
                batch['batches_by_topic'][topic] = [path]
                batch['topic_counts'][topic] = len(rows)
                batch['committed_offsets'][topic + ':0'] = len(rows)
            return batch

        def close(self):
            pass

    monkeypatch.setattr(pipeline, 'StreamProducer', Producer)
    monkeypatch.setattr(pipeline, 'RawConsumer', Consumer)
    monkeypatch.setattr(pipeline.TopicManager, 'ensure_topics', staticmethod(lambda **_: None))
    return Consumer


def test_empty_poll_before_the_last_topic_arrives_does_not_fail_the_run(monkeypatch):
    _fake_transport(monkeypatch, [['reviews'], [], ['products']])

    result = pipeline.stage_2_kafka_produce_and_consume([PRODUCT], [REVIEW], [], effective_mode='integration')

    assert result['topic_counts'][settings.kafka.topic_products] == 1


def test_consumer_that_never_delivers_stops_after_the_wait_budget(monkeypatch):
    consumer = _fake_transport(monkeypatch, [['reviews'], []])
    clock = iter(range(0, 10_000, 10))
    monkeypatch.setattr(pipeline, 'time', SimpleNamespace(monotonic=lambda: next(clock)), raising=False)

    with pytest.raises(RuntimeError, match='Consumed fewer records'):
        pipeline.stage_2_kafka_produce_and_consume([PRODUCT], [REVIEW], [], effective_mode='integration')
    assert consumer.calls < 20

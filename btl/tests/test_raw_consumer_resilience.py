"""Regression tests for RawConsumer wire deserialization safety, offset rollback, and ReplayEngine clock preservation."""

from types import SimpleNamespace
import json
import pytest

from config.settings import settings
from kafka.consumers.raw_consumer import RawConsumer
from kafka.producers.replay_engine import ReplayEngine
from storage.storage_manager import storage

pytestmark = pytest.mark.unit


class FakeTopicPartition( SimpleNamespace ):
    def __hash__(self):
        return hash((self.topic, self.partition))

    def __eq__(self, other):
        return (self.topic, self.partition) == (getattr(other, "topic", None), getattr(other, "partition", None))


class ScriptedKafkaConsumer:
    def __init__(self, tp, records):
        self.tp = tp
        self._records = list(records)
        self._pos = 0
        self.committed = {}
        self.seeks = []
        self.closed = False

    def assignment(self):
        return {self.tp}

    def poll(self, timeout_ms=0, max_records=100):
        if self._pos >= len(self._records):
            return {}
        end = min(len(self._records), self._pos + max_records)
        chunk = self._records[self._pos : end]
        self._pos = end
        return {self.tp: chunk}

    def end_offsets(self, partitions):
        return {p: len(self._records) for p in partitions}

    def position(self, tp):
        return self._pos

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))
        self._pos = offset

    def commit(self, offsets):
        for tp, meta in offsets.items():
            self.committed[tp] = meta.offset

    def close(self):
        self.closed = True


def _valid_review_envelope(review_id="r-valid-1"):
    payload = {
        "review_id": review_id,
        "product_id": "p-1",
        "user_id": "anon_0123456789abcdef",
        "rating": 5.0,
        "review_title": "Good",
        "review_text": "Solid build quality",
        "review_date": "2026-11-01T10:00:00Z",
        "source_group": "simulation",
        "acquisition_method": "generated",
    }
    return {
        "event_id": f"evt-{review_id}",
        "event_type": "REVIEW",
        "event_time": "2026-11-01T10:00:00Z",
        "ingested_at": "2026-11-01T10:00:05Z",
        "source": "unit_test",
        "schema_version": "1.0",
        "payload": payload,
    }


def test_raw_consumer_init_does_not_deserialize_json_inside_poll(monkeypatch):
    captured_kwargs = {}

    def fake_kafka_consumer(*topics, **kwargs):
        captured_kwargs.update(kwargs)

        class Dummy:
            def topics(self):
                return set()

        return Dummy()

    import kafka

    monkeypatch.setattr(kafka, "KafkaConsumer", fake_kafka_consumer)
    rc = RawConsumer()
    rc._init_consumer([settings.kafka.topic_reviews])
    val_deser = captured_kwargs.get("value_deserializer")
    key_deser = captured_kwargs.get("key_deserializer")
    # Malformed UTF-8 and truncated JSON bytes must NOT raise inside KafkaConsumer.poll()
    if val_deser is not None:
        assert val_deser(b"\xff\xfe{not-utf8") == b"\xff\xfe{not-utf8"
        assert val_deser(b'{"truncated": ') == b'{"truncated": '
    if key_deser is not None:
        key_deser(b"\xff\xfebad-key")


def test_poison_pill_wire_bytes_route_to_dlq_without_blocking_valid_records():
    topic = settings.kafka.topic_reviews
    tp = FakeTopicPartition(topic=topic, partition=0)
    raw_records = [
        SimpleNamespace(topic=topic, partition=0, offset=0, key=b"\xffbadkey", value=b"\xff\xfecorrupt-utf8", headers=[]),
        SimpleNamespace(topic=topic, partition=0, offset=1, key=b"k1", value=b'{"broken_json":', headers=[]),
        SimpleNamespace(
            topic=topic,
            partition=0,
            offset=2,
            key=b"r-valid-1",
            value=json.dumps(_valid_review_envelope("r-valid-1")).encode("utf-8"),
            headers=[],
        ),
    ]
    rc = RawConsumer()
    fake = ScriptedKafkaConsumer(tp, raw_records)
    rc.consumer = fake

    result = rc.consume_batch_once(topics=[topic], max_records=10, timeout_ms=200)
    assert result["records_consumed"] == 3
    assert result["records_dlq"] == 2
    assert result["records_valid"] == 1
    assert fake.committed[tp] == 3
    dlq_files = storage.list_objects("bronze/dead-letter")
    assert len(dlq_files) >= 2


def test_bronze_write_failure_rolls_back_consumer_position_preventing_offset_skip(monkeypatch):
    topic = settings.kafka.topic_reviews
    tp = FakeTopicPartition(topic=topic, partition=0)
    raw_records = [
        SimpleNamespace(
            topic=topic,
            partition=0,
            offset=0,
            key=b"r1",
            value=json.dumps(_valid_review_envelope("r1")).encode("utf-8"),
            headers=[],
        ),
        SimpleNamespace(
            topic=topic,
            partition=0,
            offset=1,
            key=b"r2",
            value=json.dumps(_valid_review_envelope("r2")).encode("utf-8"),
            headers=[],
        ),
    ]
    rc = RawConsumer()
    fake = ScriptedKafkaConsumer(tp, raw_records)
    rc.consumer = fake

    orig_save = rc.save_raw_batch
    attempts = {"count": 0}

    def flaky_save(t, recs, timestamp_field=None):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise OSError("Transient storage write failure")
        return orig_save(t, recs, timestamp_field=timestamp_field)

    monkeypatch.setattr(rc, "save_raw_batch", flaky_save)

    with pytest.raises(OSError, match="Transient storage write failure"):
        rc.consume_batch_once(topics=[topic], max_records=10, timeout_ms=200)

    assert tp not in fake.committed
    assert (tp, 0) in fake.seeks

    # Retry on the SAME RawConsumer instance must re-read offsets 0 and 1 instead of returning 0 records
    recovered = rc.consume_batch_once(topics=[topic], max_records=10, timeout_ms=200)
    assert recovered["records_valid"] == 2
    assert fake.committed[tp] == 2


def test_replay_engine_preserves_observation_clock_and_marks_snapshot_replay(tmp_path):
    dataset = tmp_path / "live_reviews.json"
    original_time = "2026-10-15T08:30:00Z"
    dataset.write_text(
        json.dumps(
            [
                {
                    "review_id": "rev-101",
                    "product_id": "prod-9",
                    "user_id": "anon_0123456789abcdef",
                    "rating": 4.0,
                    "review_text": "Observed historical review",
                    "review_date": original_time,
                    "source_group": "marketplace",
                    "acquisition_method": "live",
                }
            ]
        ),
        encoding="utf-8",
    )

    sent = []

    class CapturingProducer:
        def send_message(self, topic, key=None, value=None, **kwargs):
            sent.append((topic, key, dict(value)))
            return {"event_id": "e1"}, {"status": "BUFFERED"}

        def close(self):
            pass

    engine = ReplayEngine(producer=CapturingProducer())
    res = engine.replay_dataset(dataset, settings.kafka.topic_reviews, rate=0)
    assert res["emitted"] == 1
    _, key, payload = sent[0]
    assert payload["review_date"] == original_time
    assert payload["acquisition_method"] == "snapshot_replay"
    assert payload["original_acquisition_method"] == "live"

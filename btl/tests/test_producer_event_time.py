"""The envelope's event_time is observation time; the send clock belongs in ingested_at only."""
import pytest

from kafka.producers.stream_producer import StreamProducer

pytestmark = pytest.mark.unit


def test_record_without_observation_time_keeps_event_time_unknown():
    envelope, _ = StreamProducer(enable_offline_buffer=True).send_message('raw.products', None, {'product_id': 'p1'})
    assert envelope['event_time'] is None
    assert envelope['ingested_at']


def test_observed_time_is_kept_as_event_time():
    envelope, _ = StreamProducer(enable_offline_buffer=True).send_message(
        'raw.reviews', None, {'review_id': 'r1', 'review_date': '2026-12-01'})
    assert envelope['event_time'] == '2026-12-01'

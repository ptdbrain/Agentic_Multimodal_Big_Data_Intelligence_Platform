import pandas as pd
import pytest
from analytics.anomaly.review_burst import ReviewBurstDetector
from analytics.anomaly.rating_anomaly import RatingAnomalyDetector

pytestmark = pytest.mark.unit


def test_future_reviews_cannot_erase_past_burst():
    rows=[]
    for h,n in [(0,1),(1,1),(2,10)]:
        rows.extend(dict(review_id=f'{h}_{i}',product_id='p1',rating=5,review_date=f'2026-10-01T{h:02}:00:00Z') for i in range(n))
    before=ReviewBurstDetector.detect_bursts(pd.DataFrame(rows))
    rows.extend(dict(review_id=f'later_{i}',product_id='p1',rating=5,review_date='2026-10-02T00:00:00Z') for i in range(100))
    after=ReviewBurstDetector.detect_bursts(pd.DataFrame(rows))
    past=[a for a in after if pd.Timestamp(a['timestamp']) < pd.Timestamp('2026-10-02',tz='UTC')]
    assert past == before
    assert len(before) == 1


def test_rating_baseline_uses_calendar_days():
    rows=[]
    for date,rating in [('2026-01-01',5),('2026-01-02',5),('2026-10-01',1)]:
        rows.extend(dict(review_id=f'{date}_{i}',product_id='p1',rating=rating,review_date=date) for i in range(3))
    assert RatingAnomalyDetector.detect_rating_drops(pd.DataFrame(rows),window_days=7) == []


def test_rating_baseline_weights_review_volume():
    rows=[]
    for date,rating,n in [('2026-10-01',1,1),('2026-10-02',5,9),('2026-10-03',4,3)]:
        rows.extend(dict(review_id=f'{date}_{i}',product_id='p1',rating=rating,review_date=date) for i in range(n))
    a=RatingAnomalyDetector.detect_rating_drops(pd.DataFrame(rows),drop_threshold=.5)
    assert len(a) == 1
    assert a[0]['baseline_rating'] == 4.6


def test_temporal_detectors_drop_invalid_dates_without_losing_valid_rows():
    rows = [
        dict(review_id='r1', product_id='p1', rating=5, review_date='2026-10-01'),
        dict(review_id='r2', product_id='p1', rating=5, review_date='2026-10-02'),
        dict(review_id='bad', product_id='p1', rating=5, review_date='bad-date'),
    ]
    assert RatingAnomalyDetector.detect_rating_drops(
        pd.DataFrame(rows), min_history_days=2
    ) == []
    assert ReviewBurstDetector.detect_bursts(
        pd.DataFrame(rows), min_history_points=2
    ) == []


def test_anomaly_events_carry_run_and_baseline_metadata():
    rows = []
    for h, n in [(0, 1), (1, 1), (2, 10)]:
        rows.extend(dict(review_id=f'{h}_{i}', product_id='p1', rating=5,
                         review_date=f'2026-10-01T{h:02}:00:00Z') for i in range(n))
    event = ReviewBurstDetector.detect_bursts(
        pd.DataFrame(rows), run_id='run-1', data_quality_status='valid'
    )[0]
    assert event['run_id'] == 'run-1'
    assert event['data_quality_status'] == 'valid'
    assert event['baseline_window_hours'] == 24
    assert event['baseline_sample_size'] >= 2


def test_price_anomaly_skips_untimed_candidates_and_schema_supports_large_scores():
    from pathlib import Path
    import numpy as np
    from analytics.anomaly.price_anomaly import PriceAnomalyDetector
    from database.warehouse import WarehouseManager

    prices = pd.DataFrame(
        [
            {'product_id': 'p1', 'price': 100.0, 'currency': 'USD', 'timestamp': '2026-10-01T00:00:00Z'},
            {'product_id': 'p1', 'price': 100.0, 'currency': 'USD', 'timestamp': '2026-10-02T00:00:00Z'},
            {'product_id': 'p1', 'price': 100.0, 'currency': 'USD', 'timestamp': '2026-10-03T00:00:00Z'},
            {'product_id': 'p1', 'price': 2500.0, 'currency': 'USD', 'timestamp': '2026-10-04T00:00:00Z'},
            {'product_id': 'p1', 'price': 9999.0, 'currency': 'USD', 'timestamp': None},
            {'product_id': 'p1', 'price': 8888.0, 'currency': 'USD', 'timestamp': np.nan},
        ]
    )
    z_anomalies = PriceAnomalyDetector.detect_zscore_anomalies(prices, threshold=3.0, min_points=4)
    assert len(z_anomalies) == 1
    assert z_anomalies[0]['score'] >= 1000.0
    assert z_anomalies[0]['timestamp'] == '2026-10-04T00:00:00Z'

    iqr_prices = pd.DataFrame(
        [
            {'product_id': 'p2', 'price': 100.0, 'currency': 'USD', 'timestamp': '2026-10-01T00:00:00Z'},
            {'product_id': 'p2', 'price': 110.0, 'currency': 'USD', 'timestamp': '2026-10-02T00:00:00Z'},
            {'product_id': 'p2', 'price': 120.0, 'currency': 'USD', 'timestamp': '2026-10-03T00:00:00Z'},
            {'product_id': 'p2', 'price': 5000.0, 'currency': 'USD', 'timestamp': None},
        ]
    )
    iqr_anomalies = PriceAnomalyDetector.detect_iqr_anomalies(iqr_prices, min_points=3)
    assert all(a['timestamp'] not in ('None', 'NaT', 'nan', '') for a in iqr_anomalies)

    schema_sql = (Path(__file__).resolve().parents[1] / 'database' / 'schema.sql').read_text(encoding='utf-8')
    assert '\n    score NUMERIC(5, 2)' not in schema_sql
    assert '\n    score DOUBLE PRECISION NOT NULL' in schema_sql

    # Verify PostgreSQL migration widens legacy NUMERIC(5, 2) score column
    executed_sql = []

    class FakePgCursor:
        def __init__(self):
            self._last_sql = ""

        def execute(self, sql, params=None):
            self._last_sql = sql
            executed_sql.append(sql)

        def fetchall(self):
            return [('event_id', 'NO'), ('score', 'NO')]

        def fetchone(self):
            return ('numeric',)

    class FakePgConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def cursor(self):
            return FakePgCursor()

    wh = object.__new__(WarehouseManager)
    wh._engine_type = 'postgres'
    wh._conn = FakePgConn()
    wh._migrate_anomaly_schema()
    assert any('ALTER TABLE anomaly_events ALTER COLUMN score TYPE DOUBLE PRECISION' in s for s in executed_sql)

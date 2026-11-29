"""A publication states how far its observations reach, at the precision that was observed."""
import datetime
import sqlite3

import pandas as pd
import pytest

from database.export_gold import observed_through
from database.warehouse import WarehouseManager
from serving.store import ServingStore
from spark.batch.article_etl import publish_articles
from tests.test_article_history import observed

pytestmark = pytest.mark.unit


def mart(*values):
    return pd.DataFrame({'data_as_of': list(values)})


def test_commerce_reaches_the_latest_mart_observation_day():
    frames = {'product_daily_stats': mart('2026-11-20', '2026-11-20'),
              'price_daily_stats': mart(datetime.date(2026, 11, 24)),
              'brand_daily_stats': mart(pd.Timestamp('2026-11-21')),
              'products': pd.DataFrame({'data_as_of': ['2030-01-01']})}
    assert observed_through(frames) == '2026-11-24'


@pytest.mark.parametrize('frames', [{}, {'price_daily_stats': mart()}, {'price_daily_stats': mart(None, pd.NaT)},
                                    {'price_daily_stats': pd.DataFrame({'date': ['2026-11-24']})}])
def test_unknown_observation_time_stays_unknown(frames):
    assert observed_through(frames) is None


def test_a_day_is_stored_as_a_day_not_as_midnight(tmp_path):
    connection = sqlite3.connect(tmp_path / 'serving.sqlite')
    store = ServingStore(connection, 'tiki', 'marketplace')
    store.initialize()
    with connection:
        store.stage_publication('g1', 'run-one', 'commerce', data_as_of='2026-11-24')
    assert connection.execute('SELECT data_as_of FROM serving_generation').fetchone()[0] == '2026-11-24'
    with pytest.raises(ValueError, match='timezone'), connection:
        store.stage_publication('g2', 'run-two', 'commerce', data_as_of='2026-11-24T10:00:00')


def published_as_of():
    wh = WarehouseManager(mode='test')
    try:
        return wh.query('SELECT data_as_of FROM serving_generation')['data_as_of'].tolist()
    finally:
        wh.close()


def test_articles_reach_the_latest_credible_publication_time():
    publish_articles([observed('one', published='2026-11-01T08:00:00+07:00'),
                      observed('two', published='2026-11-01T09:30:00+07:00')], mode='test', run_id='first')
    assert published_as_of() == ['2026-11-01T02:30:00+00:00']
    # An article dated after it was collected cannot extend what was observed.
    publish_articles([observed('three', published='2027-01-01T00:00:00+07:00')], mode='test', run_id='second')
    assert published_as_of() == ['2026-11-01T02:30:00+00:00']


def test_articles_without_publication_time_leave_the_reach_unknown():
    publish_articles([observed('one', published=None)], mode='test', run_id='first')
    assert published_as_of() == [None]

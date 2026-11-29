"""Real reviewer ids are pseudonymised with a private key that is not part of this public repository."""
import hashlib
import json

import pytest

from ingestion.privacy import anonymize_user_id, is_anonymized_user_id, sanitize_record_pii

pytestmark = pytest.mark.unit

KEY = 'k' * 40
RAW = {'review_id': 'r1', 'product_id': 'p1', 'user_id': 'raw-fixture-user', 'email': 'a@example.invalid'}
PUBLIC_SALT_HASH = 'anon_' + hashlib.sha256(b'sentinel-pii-v1:raw-fixture-user').hexdigest()[:16]


@pytest.fixture
def no_key(monkeypatch):
    monkeypatch.delenv('PII_HASH_KEY', raising=False)


@pytest.mark.parametrize('mode', ['local', 'test', 'integration', 'production'])
def test_a_raw_id_is_never_hashed_without_a_private_key(no_key, monkeypatch, mode):
    monkeypatch.setenv('RUNTIME_MODE', mode)
    with pytest.raises(RuntimeError, match='PII_HASH_KEY'):
        anonymize_user_id('raw-fixture-user')


def test_a_guessable_short_key_is_refused_without_echoing_it(monkeypatch):
    monkeypatch.setenv('PII_HASH_KEY', 'short-secret')
    with pytest.raises(RuntimeError, match='PII_HASH_KEY') as refused:
        anonymize_user_id('raw-fixture-user')
    assert 'short-secret' not in str(refused.value)


def test_pseudonyms_depend_on_the_key_and_are_stable_under_it(monkeypatch):
    monkeypatch.setenv('PII_HASH_KEY', KEY)
    first = anonymize_user_id('raw-fixture-user')
    assert first == anonymize_user_id(' raw-fixture-user ')
    assert is_anonymized_user_id(first) and first != PUBLIC_SALT_HASH
    monkeypatch.setenv('PII_HASH_KEY', 'z' * 40)
    assert anonymize_user_id('raw-fixture-user') != first


@pytest.mark.parametrize('value', [None, '', 'nan', 'anon_redacted', PUBLIC_SALT_HASH])
def test_values_that_need_no_hashing_need_no_key(no_key, value):
    assert is_anonymized_user_id(anonymize_user_id(value))


def test_removing_the_id_needs_no_key(no_key):
    assert sanitize_record_pii(RAW, remove_user_id=True) == {
        'review_id': 'r1', 'product_id': 'p1', 'user_id': 'anon_redacted'}


def test_diagnostic_copies_redact_raw_ids_and_keep_existing_pseudonyms(no_key):
    assert sanitize_record_pii(RAW, hash_raw_ids=False)['user_id'] == 'anon_redacted'
    known = dict(RAW, user_id=PUBLIC_SALT_HASH)
    assert sanitize_record_pii(known, hash_raw_ids=False)['user_id'] == PUBLIC_SALT_HASH


def test_streaming_quarantine_never_needs_the_key(no_key):
    from spark.streaming.spark_streaming_job import _privacy_safe_quarantine_payload
    stored = json.loads(_privacy_safe_quarantine_payload(json.dumps({'payload': RAW})))
    assert stored['payload']['user_id'] == 'anon_redacted' and 'email' not in stored['payload']


def test_generated_ids_stay_reproducible_without_any_private_key(no_key):
    from data.generator import generate_products, generate_reviews
    from ingestion.crawler.mock import MockEcommerceCrawler
    reviews = generate_reviews(generate_products(seed=42), count=5, inject_anomalies=False, seed=42)
    possible = {'anon_' + hashlib.sha256(f'sentinel-pii-v1:usr_{n}'.encode()).hexdigest()[:16]
                for n in range(1000, 10000)}
    assert {row['user_id'] for row in reviews} <= possible
    mock = MockEcommerceCrawler(seed=42).crawl_category('laptop', max_products=1, reviews_per_product=2)
    assert all(is_anonymized_user_id(row['user_id']) for row in mock['reviews'])


def test_the_public_salt_is_only_used_for_generated_data():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    folders = ('ingestion', 'spark', 'kafka', 'serving', 'scripts', 'orchestration', 'database', 'data')
    holders = {path.relative_to(root).as_posix() for folder in folders for path in (root / folder).rglob('*.py')
               if 'sentinel-pii-v1' in path.read_text(encoding='utf-8')}
    assert holders == {'data/generator.py'}


@pytest.mark.spark
def test_spark_silver_redacts_an_id_that_bypassed_ingestion(no_key, spark_session):
    from spark.batch.spark_etl_job import SparkBatchETLJob
    rows = [('r1', 'p1', 'raw-fixture-user'), ('r2', 'p1', PUBLIC_SALT_HASH), ('r3', 'p1', None)]
    frame = spark_session.createDataFrame(rows, 'review_id string, product_id string, user_id string')
    cleaned = SparkBatchETLJob(spark=spark_session).redact_raw_user_ids(frame)
    assert {row.review_id: row.user_id for row in cleaned.collect()} == {
        'r1': 'anon_redacted', 'r2': PUBLIC_SALT_HASH, 'r3': 'anon_redacted'}

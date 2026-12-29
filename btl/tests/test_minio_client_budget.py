"""A slow MinIO write right after boot must not abort a run (and strand its lease)."""
import pytest

from storage.minio_backend import MinIOBackend

pytestmark = pytest.mark.unit


def test_minio_client_tolerates_slow_writes_and_retries_reads():
    pool = MinIOBackend(endpoint='127.0.0.1:1', access_key='k', secret_key='s', bucket='b').client._http
    assert pool.connection_pool_kw['timeout'].read_timeout >= 30
    assert pool.connection_pool_kw['retries'].read >= 2

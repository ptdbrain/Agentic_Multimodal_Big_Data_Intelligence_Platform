import threading,time
import pytest

pytestmark = pytest.mark.unit


def test_two_writers_serialize_and_nested_publication_is_reentrant(tmp_path):
    from storage.write_lock import write_lock
    path=str(tmp_path/'table')
    values=[]
    def writer():
        with write_lock(path):
            old=len(values)
            time.sleep(.01)
            with write_lock(path):
                assert len(values)==old
                values.append(1)
    threads=[threading.Thread(target=writer) for _ in range(2)]
    for t in threads:t.start()
    for t in threads:t.join(timeout=5)
    assert all(not t.is_alive() for t in threads)
    assert len(values)==2


def test_remote_s3a_write_lock_uses_autocommit_and_two_key_advisory_lock(monkeypatch):
    import database.warehouse as warehouse_mod
    from storage.write_lock import write_lock

    events = []

    class FakeCursor:
        def execute(self, sql, params=None):
            events.append(('execute', conn.autocommit, sql, params))

    class FakeConn:
        def __init__(self):
            self.autocommit = False
            self.closed = False

        def cursor(self):
            return FakeCursor()

        def close(self):
            self.closed = True
            events.append(('close', self.autocommit))

    conn = FakeConn()

    class FakeWarehouse:
        def __init__(self, mode=None):
            self._conn = conn

    monkeypatch.setattr(warehouse_mod, 'WarehouseManager', FakeWarehouse)

    with write_lock('s3a://sentinel-data/gold/product_daily_stats'):
        assert conn.autocommit is True

    assert conn.closed is True
    exec_calls = [e for e in events if e[0] == 'execute']
    assert len(exec_calls) == 1
    _, was_autocommit, sql, params = exec_calls[0]
    assert was_autocommit is True, 'Advisory lock connection must enable autocommit to avoid idle-in-transaction timeouts'
    assert 'pg_advisory_lock(hashtext(' in sql and len(params) == 2, 'Advisory lock must use 64-bit two-key lock space'

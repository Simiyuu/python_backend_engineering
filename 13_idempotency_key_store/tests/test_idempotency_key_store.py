import sys
import threading 
from pathlib import Path 

import pytest

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from idempotency_key_store import (
    OUTCOME_ACQUIRED,
    OUTCOME_IN_PROGRESS, 
    OUTCOME_REPLAY,
    STATUS_COMPLETED,
    STATUS_IN_PROGRESS,
    IdempotencyKeyStore,
    IdempotencyMismatchError,
    StaleLockError,
    fingerprint_request,
)

class FakeClock:
    def __init__(self, start=100.0):
        self.now = start 

    def __call__(self):
        return self.now 

    def advance(self, seconds):
        self.now += seconds

@pytest.fixture
def clock():
    return FakeClock(100.0)

@pytest.fixture
def store(clock):
    s = IdempotencyKeyStore(db_path=":memory:", clock=clock)
    yield s 
    s.close()

def test_fingerprint_ignores_dict_key_order():
    h1 = fingerprint_request("POST", "/payments", {"amount": 500, "currency": "KES"})
    h2 = fingerprint_request("POST", "/payments", {"currency": "KES", "amount": 500})
    h3 = fingerprint_request("POST", "/payments", {"amount": 600, "currency": "KES"})
    assert h1 == h2
    assert h1 != h3 

def test_acquire_complete_and_replay(store):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    acq = store.begin("tenant_a", "key_1", req_hash, "worker_1", ttl_seconds=60.0, lock_ttl_seconds=10.0)
    assert acq.outcome == OUTCOME_ACQUIRED
    assert acq.fence_token == 1
    assert acq.attempts == 1
    assert acq.recovered is False 

    completed = store.complete(
        "tenant_a",
        "key_1",
        acq.fence_token,
        201,
        '{"status":"paid"}',
        headers={"x-request-id": "req-1"},
    )
    assert completed.status == STATUS_COMPLETED
    assert completed.lock_owner is None 
    assert completed.lock_expires_at is None 
    assert completed.response.status_code == 201
    assert completed.response.body == '{"status":"paid"}'
    assert completed.response.headers == {"x-request-id": "req-1"}

    replay = store.begin("tenant_a", "key_1", req_hash, "worker_2")
    assert replay.outcome == OUTCOME_REPLAY 
    assert replay.response == completed.response

def test_in_progress_returns_retry_after(store, clock):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    store.begin("t1", "k1", req_hash, "w1", ttl_seconds=60.0, lock_ttl_seconds=10.0)

    clock.advance(4.0)
    busy = store.begin("t1", "k1", req_hash, "w2", ttl_seconds=60.0,lock_ttl_seconds=10.0)
    assert busy.outcome == OUTCOME_IN_PROGRESS 
    assert busy.retry_after == pytest.approx(6.0)

def test_scope_isolation(store):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    r1 = store.begin("tenant_a", "same_key", req_hash, "w1")
    r2 = store.begin("tenant_b", "same_key", req_hash, "w2")
    assert r1.outcome == OUTCOME_ACQUIRED 
    assert r2.outcome == OUTCOME_ACQUIRED 
    assert r1.fence_token == 1
    assert r2.fence_token == 1

def test_payload_mismatch_raises(store):
    h1 = fingerprint_request("POST", "/pay", {"amount": 100})
    h2 = fingerprint_request("POST", "/pay", {"amount": 999})
    store.begin("t1", "k1", h1, "w1")

    with pytest.raises(IdempotencyMismatchError):
        store.begin("t1", "k1", h2, "w2")

def test_expired_lock_recovery_and_stale_fencing(store, clock):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    r1 = store.begin("t1", "k1", req_hash, "w1", ttl_seconds=60.0, lock_ttl_seconds=10.0)

    clock.advance(10.0)
    r2 = store.begin("t1", "k1", req_hash, "w2", ttl_seconds=60.0, lock_ttl_seconds=10.0)
    assert r2.outcome == OUTCOME_ACQUIRED 
    assert r2.recovered is True 
    assert r2.fence_token == r1.fence_token + 1 
    assert r2.attempts == 2 

    with pytest.raises(StaleLockError):
        store.complete("t1", "k1", r1.fence_token, 200, "stale")

    assert store.abort("t1", "k1", r1.fence_token) is False

    rec = store.complete("t1", "k1", r2.fence_token, 201, "fresh")
    assert rec.status == STATUS_COMPLETED 
    assert rec.response.body == "fresh"

def test_complete_rejects_missing_or_already_completed_key(store):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    with pytest.raises(StaleLockError):
        store.complete("t1", "missing", 1, 200, "nope")

    r1 = store.begin("t1", "k1", req_hash, "w1")
    store.complete("t1", "k1", r1.fence_token, 201, "ok")

    with pytest.raises(StaleLockError):
        store.complete("t1", "k1", r1.fence_token, 201, "duplicate")

    assert store.abort("t1", "k1", r1.fence_token) is False 

def test_abort_releases_lock_cleanly(store):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    r1 = store.begin("t1", "k1", req_hash, "w1")
    assert store.abort("t1", "k1", r1.fence_token) is True
    assert store.get_record("t1", "k1") is None

    r2 = store.begin("t1", "k1", req_hash, "w2")
    assert r2.outcome == OUTCOME_ACQUIRED 
    assert r2.recovered is False 
    assert r2.fence_token == 1 
    assert r2.attempts == 1

def test_get_record_tracks_state_transitions(store):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    assert store.get_record("t1", "k1") is None 

    r1 = store.begin("t1", "k1", req_hash, "w1")
    in_prog = store.get_record("t1", "k1")
    assert in_prog.status == STATUS_IN_PROGRESS
    assert in_prog.lock_owner == "w1"
    assert in_prog.response is None 

    store.complete("t1", "k1", r1.fence_token, 200, "done")
    done = store.get_record("t1", "k1")
    assert done.status == STATUS_COMPLETED 
    assert done.response.body == "done"

def test_expiry_reacquire_and_purge_expired(store, clock):
    req_hash = fingerprint_request("POST", "/pay", {"amount": 100})
    r1 = store.begin("t1", "k1", req_hash, "w1", ttl_seconds=20.0, lock_ttl_seconds=10.0)
    store.complete("t1", "k1", r1.fence_token, 201, "old", ttl_seconds=30.0)
    store.begin("t1", "k2", req_hash, "w1", ttl_seconds=50.0, lock_ttl_seconds=10.0)

    assert store.purge_expired() == 0

    clock.advance(30.0)
    reacquired = store.begin("t1", "k1", req_hash, "w2", ttl_seconds=40.0, lock_ttl_seconds=10.0)
    assert reacquired.outcome == OUTCOME_ACQUIRED
    assert reacquired.recovered is False
    assert reacquired.attempts == 1

    assert store.purge_expired(before=149.9) == 0
    assert store.purge_expired(before=150.0) == 1
    assert store.get_record("t1", "k2") is None
    assert store.get_record("t1", "k1") is not None

def test_concurrent_begin_allows_single_winner(tmp_path):
    db_file = str(tmp_path / "concurrent.db")
    init_store = IdempotencyKeyStore(db_path=db_file, clock=lambda: 100.0)
    init_store.close()

    req_hash = fingerprint_request("POST", "/charge", {"amount": 500})
    workers = 6
    barrier = threading.Barrier(workers, timeout=5.0)
    outcomes = []
    errors = []
    lock = threading.Lock()

    def run_worker(idx):
        local_store = IdempotencyKeyStore(db_path=db_file, clock=lambda: 100.0)
        try:
            barrier.wait()
            res = local_store.begin("t1", "hot_key", req_hash, f"w{idx}", ttl_seconds=60.0, lock_ttl_seconds=30.0)
            with lock:
                outcomes.append(res.outcome)
        except Exception as exc:
            with lock:
                errors.append(exc)
        finally:
            local_store.close()

    threads = [threading.Thread(target=run_worker, args=(i,)) for i in range(workers)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    assert errors == []
    assert outcomes.count(OUTCOME_ACQUIRED) == 1 
    assert outcomes.count(OUTCOME_IN_PROGRESS) == workers - 1

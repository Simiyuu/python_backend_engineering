import sys 
import threading 
from pathlib import Path

import pytest 

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lease_lock_manager import (
    InvalidLeaseError,
    LeaseLockManager,
    LockAlreadyHeldError,
    StaleFenceError,
)

class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start 

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds  

@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()

@pytest.fixture
def manager(tmp_path: Path, clock: FakeClock) -> LeaseLockManager:
    return LeaseLockManager(tmp_path / "leases.db", default_ttl_seconds=10.0, clock=clock)

def test_init_and_argument_validation(tmp_path: Path) -> None:
    with pytest.raises(InvalidLeaseError):
        LeaseLockManager(":memory:")
    with pytest.raises(InvalidLeaseError):
        LeaseLockManager(tmp_path / "bad.db", default_ttl_seconds=0)
    with pytest.raises(InvalidLeaseError):
        LeaseLockManager(tmp_path / "bad.db", busy_timeout_ms=-1)

    mgr = LeaseLockManager(tmp_path / "ok.db")
    with pytest.raises(InvalidLeaseError):
        mgr.acquire("  ", "w1")
    with pytest.raises(InvalidLeaseError):
        mgr.acquire("job:1", "")
    with pytest.raises(InvalidLeaseError):
        mgr.acquire("job:1", "w1", ttl_seconds=-5)
    with pytest.raises(InvalidLeaseError):
        mgr.get_lease("   ")
    with pytest.raises(InvalidLeaseError):
        mgr.verify_fence("job:1", "w1", True)
    with pytest.raises(InvalidLeaseError):
        mgr.verify_fence("job:1", "w1", 0)
    with pytest.raises(InvalidLeaseError):
        mgr.purge_expired(grace_seconds=-0.1)

def test_acquire_blocks_contenders_including_same_owner(
    manager: LeaseLockManager,
) -> None:
    first = manager.acquire("job:1", "w1")
    assert first.acquired is True 
    assert first.reason == "acquired"
    assert first.lease is not None 
    assert first.lease.fencing_token == 1 
    assert first.lease.expires_at == 1010.0

    other = manager.acquire("job:1", "w2")
    assert other.acquired is False
    assert other.reason == "already_held"
    assert other.lease == first.lease 

    same_owner = manager.acquire("job:1", "w1")
    assert same_owner.acquired is False
    assert same_owner.reason == "already_held"

    with pytest.raises(LockAlreadyHeldError):
        manager.acquire("job:1", "w2", raise_if_held=True)

def test_expiry_takeover_increments_fence_and_rejects_stale_worker(
    manager: LeaseLockManager, clock: FakeClock
) -> None:
    r1 = manager.acquire("job:1", "w1", ttl_seconds=10.0)
    assert r1.lease is not None

    # Exact expiry boundary (expires_at == now) is treated as expired
    clock.advance(10.0)
    with pytest.raises(StaleFenceError):
        manager.verify_fence("job:1", "w1", r1.lease.fencing_token)

    r2 = manager.acquire("job:1", "w2", ttl_seconds=15.0)
    assert r2.acquired is True
    assert r2.reason == "taken_over_expired"
    assert r2.lease is not None
    assert r2.lease.fencing_token == 2
    assert r2.lease.renew_count == 0 

    with pytest.raises(StaleFenceError):
        manager.verify_fence("job:1", "w1", r1.lease.fencing_token)
    with pytest.raises(StaleFenceError):
        manager.renew("job:1", "w1", r1.lease.fencing_token)
    assert manager.release("job:1", "w1", r1.lease.fencing_token) is False
    with pytest.raises(StaleFenceError):
        manager.release("job:1", "w1", r1.lease.fencing_token, strict=True)

def test_renew_extends_expiry_without_changing_token(
    manager: LeaseLockManager, clock: FakeClock
) -> None:
    r1 = manager.acquire("job:1", "w1", ttl_seconds=10.0)
    assert r1.lease is not None 

    clock.advance(6.0)
    renewed = manager.renew("job:1", "w1", r1.lease.fencing_token, ttl_seconds=20.0)
    assert renewed.fencing_token == r1.lease.fencing_token
    assert renewed.acquired_at == r1.lease.acquired_at
    assert renewed.expires_at == 1026.0
    assert renewed.renew_count == 1

    with pytest.raises(StaleFenceError):
        manager.renew("job:1", "w2", r1.lease.fencing_token)
    with pytest.raises(StaleFenceError):
        manager.renew("job:1", "w1", r1.lease.fencing_token + 1)

    clock.advance(20.0)
    with pytest.raises(StaleFenceError):
        manager.renew("job:1", "w1", r1.lease.fencing_token)

def test_release_and_purge_preserve_monotonic_sequences(
    manager: LeaseLockManager, clock: FakeClock
) -> None:
    r1 = manager.acquire("job:alpha", "w1", ttl_seconds=10.0)
    other = manager.acquire("job:beta", "w1", ttl_seconds=10.0)
    assert r1.lease is not None and other.lease is not None
    assert r1.lease.fencing_token == 1
    assert other.lease.fencing_token == 1

    assert manager.release("job:alpha", "w1", r1.lease.fencing_token) is True
    assert manager.get_lease("job:alpha") is None
    assert manager.release("job:alpha", "w1", r1.lease.fencing_token) is False

    r2 = manager.acquire("job:alpha", "w2", ttl_seconds=5.0)
    assert r2.lease is not None 
    assert r2.lease.fencing_token == 2 

    clock.advance(6.0)
    assert manager.purge_expired(grace_seconds=2.0) == 0
    assert manager.purge_expired(grace_seconds=1.0) == 1
    assert manager.get_lease("job:alpha") is None
    assert manager.get_lease("job:beta") is not None

    r3 = manager.acquire("job:alpha", "w3", ttl_seconds=5.0)
    assert r3.lease is not None 
    assert r3.lease.fencing_token == 3

def test_concurrent_acquire_grants_one_winner(tmp_path: Path) -> None:
    db_path = tmp_path / "contended.db"
    LeaseLockManager(db_path, default_ttl_seconds=30.0)

    workers = 8 
    barrier = threading.Barrier(workers)
    results = []
    errors = []
    lock = threading.Lock()

    def attempt(idx: int) -> None:
        try:
            mgr = LeaseLockManager(db_path, default_ttl_seconds=30.0)
            barrier.wait()
            res = mgr.acquire("shared:resource", f"worker-{idx}")
            with lock:
                results.append(res)
        except Exception as exc:
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Unexpected thread errors: {errors}"
    winners = [r for r in results if r.acquired]
    losers = [r for r in results if not r.acquired]
    assert len(winners) == 1
    assert len(losers) == workers - 1
    assert winners[0].lease is not None
    assert winners[0].lease.fencing_token == 1
    assert all(r.reason == "already_held" for r in losers)
    
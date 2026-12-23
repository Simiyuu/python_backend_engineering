from __future__ import annotations

from collections.abc import Iterator 
import sqlite3 
import sys 
import threading 
import time 
from pathlib import Path 

import pytest 

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from transactional_outbox import (
    LeaseLostError,
    OutboxEvent,
    OutboxRelay,
    OutboxStore,
    RelayReport,
)

class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start 

    def __call__(self) -> float:
        return self.now 

    def advance(self, seconds: float) -> None:
        self.now += seconds

@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()

@pytest.fixture
def store(clock: FakeClock) -> Iterator[OutboxStore]:
    with OutboxStore(":memory:", clock=clock, rng=lambda: 1.0) as s:
        yield s 

def test_atomic_order_and_outbox_insert(store: OutboxStore) -> None:
    ev = store.create_order_with_event("ord-1", "cust-1", 2500, event_id="evt-1")
    assert store.count_orders() == 1 
    assert ev.status == "PENDING"
    assert ev.attempts == 0 
    assert ev.payload["amount_cents"] == 2500 
    raw = store.conn.execute(
        "SELECT payload_json FROM outbox WHERE seq = ?",
        (ev.seq,),
    ).fetchone()[0]
    assert raw == '{"amount_cents":2500,"customer_id":"cust-1","order_id":"ord-1","status":"CREATED"}'

def test_duplicate_event_id_rollback_leaves_zero_partial_rows(store: OutboxStore) -> None:
    store.create_order_with_event("ord-1", "cust-1", 1000, event_id="evt-dup")
    with pytest.raises(sqlite3.IntegrityError):
        store.create_order_with_event("ord-2", "cust-2", 2000, event_id="evt-dup")
    assert store.count_orders() == 1 
    assert store.count_by_status()["PENDING"] == 1

def test_fifo_claim_and_mark_sent_lifecycle(store: OutboxStore) -> None:
    store.create_order_with_event("ord-1", "cust-1", 100, event_id="evt-1")
    store.create_order_with_event("ord-2", "cust-2", 200, event_id="evt-2")
    published: list[str] = []
    relay = OutboxRelay(store, lambda e: published.append(e.event_id))

    rep = relay.run_once("w1", batch_size=1)
    assert rep == RelayReport(
        claimed=1, sent=1, retried=0, dead=0, lease_lost=0, reaped_dead=0
    )
    assert published == ["evt-1"]

    rep2 = relay.run_once("w1", batch_size=5)
    assert rep2.sent == 1 and published == ["evt-1", "evt-2"]
    assert store.count_by_status()["SENT"] == 2

def test_transient_failure_and_exponential_backoff(
    store: OutboxStore, clock: FakeClock
) -> None:
    ev = store.create_order_with_event("ord-1", "cust-1", 500, event_id="evt-1", max_attempts=3)
    calls = 0 

    def flaky(_event: OutboxEvent) -> None:
        nonlocal calls 
        calls += 1
        if calls == 1: 
            raise ConnectionError("broker timeout")

    relay = OutboxRelay(store, flaky, base_delay=2.0, max_delay=30.0)
    r1 = relay.run_once("w1")
    assert r1.retried == 1 and calls == 1
    after_fail = store.get_event(ev.seq)
    assert after_fail is not None and after_fail.status == "PENDING"
    assert after_fail.available_at == clock.now + 2.0 # 2.0 * 2^0 * (0.5 + 0.5*1.0)

    clock.advance(1.9)
    assert relay.run_once("w1").claimed == 0 

    clock.advance(0.1)
    assert relay.run_once("w1").sent == 1 and calls == 2

def test_poison_message_dead_quarantine_and_replay(
    store: OutboxStore, clock: FakeClock
) -> None:
    ev = store.create_order_with_event(
        "ord-poison", "cust-9", 900, event_id="evt-p", max_attempts=3
    )
    should_fail = True

    def maybe_fail(_event: OutboxEvent) -> None:
        if should_fail:
            raise ValueError("bad payload")

    relay = OutboxRelay(store, maybe_fail, base_delay=1.0, max_delay=10.0)
    assert relay.run_once("w1").retried == 1
    clock.advance(1.0)
    assert relay.run_once("w1").retried == 1
    clock.advance(2.0)
    assert relay.run_once("w1").dead == 1

    dead_ev = store.get_event(ev.seq)
    assert dead_ev is not None and dead_ev.status == "DEAD" and dead_ev.attempts == 3
    assert relay.run_once("w1").claimed == 0

    should_fail = False
    store.replay_dead(ev.seq)
    assert relay.run_once("w1").sent == 1
    sent_ev = store.get_event(ev.seq)
    assert sent_ev is not None and sent_ev.status == "SENT"

def test_lease_expiry_recovery_and_worker_fencing(
    store: OutboxStore, clock: FakeClock
) -> None:
    ev = store.create_order_with_event("ord-1", "cust-1", 300, event_id="evt-1", max_attempts=3)
    batch1, _ = store.claim_batch("w1", lease_seconds=10.0)
    assert len(batch1) == 1 

    clock.advance(10.0)
    batch2, _ = store.claim_batch("w2", lease_seconds=10.0)
    assert len(batch2) == 1 and batch2[0].attempts == 2

    with pytest.raises(LeaseLostError):
        store.mark_sent(ev.seq, "w1")

    store.mark_sent(ev.seq, "w2")
    final_ev = store.get_event(ev.seq)
    assert final_ev is not None and final_ev.status == "SENT"

def test_final_attempt_lease_expiry_reaped_to_dead(
    store: OutboxStore, clock: FakeClock
) -> None:
    ev = store.create_order_with_event(
        "ord-last", "cust-1", 400, event_id="evt-last", max_attempts=1
    )
    batch, _ = store.claim_batch("w1", lease_seconds=5.0)
    assert len(batch) == 1 and batch[0].attempts == 1

    clock.advance(5.0)
    batch2, reaped = store.claim_batch("w2", lease_seconds=5.0)
    assert batch2 == [] and reaped == 1

    final_ev = store.get_event(ev.seq)
    assert final_ev is not None and final_ev.status == "DEAD" and final_ev.attempts == 1

def test_idempotent_consumer_deduplication(store: OutboxStore) -> None:
    ev = store.create_order_with_event("ord-1", "cust-1", 700, event_id="evt-idem")
    side_effects: list[str] = []

    first = store.process_idempotently(
        "email_service", ev, lambda e: side_effects.append(e.event_id)
    )
    second = store.process_idempotently(
        "email_service", ev, lambda e: side_effects.append(e.event_id)
    )
    other_consumer = store.process_idempotently(
        "billing_service", ev, lambda e: side_effects.append(f"bill:{e.event_id}")
    )

    assert first is True and second is False and other_consumer is True
    assert side_effects == ["evt-idem", "bill:evt-idem"]

def test_file_reopen_concurrent_two_workers_zero_dupes(tmp_path: Path) -> None:
    db_path = str(tmp_path / "outbox_test.db")
    with OutboxStore(db_path) as writer:
        for i in range(100):
            writer.create_order_with_event(
                f"ord-{i}", f"cust-{i % 5}", 100 + i, event_id=f"evt-{i}"
            )
    claimed_by_worker: dict[str, list[int]] = {"w1": [], "w2": []}
    errors: list[Exception] = []
    lock = threading.Lock()
    barrier = threading.Barrier(2)

    def worker_loop(wid: str) -> None:
        try:
            with OutboxStore(db_path) as s:
                def pub(ev: OutboxEvent) -> None:
                    time.sleep(0.001)
                    with lock:
                        claimed_by_worker[wid].append(ev.seq)

                barrier.wait()
                relay = OutboxRelay(s, pub)
                while True:
                    rep = relay.run_once(wid, batch_size=5, lease_seconds=30.0)
                    if rep.claimed == 0:
                        break
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=worker_loop, args=("w1",))
    t2 = threading.Thread(target=worker_loop, args=("w2",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert not errors, f"worker errors: {errors}"
    all_seqs = claimed_by_worker["w1"] + claimed_by_worker["w2"]
    assert len(all_seqs) == 100 and len(set(all_seqs)) == 100
    with OutboxStore(db_path) as check:
        assert check.count_by_status() == {
            "PENDING": 0,
            "IN_FLIGHT": 0,
            "SENT": 100,
            "DEAD": 0,
        }


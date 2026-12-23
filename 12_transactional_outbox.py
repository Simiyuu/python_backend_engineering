from __future__ import annotations

from dataclasses import dataclass 
import json 
import os 
import random 
import sqlite3 
import tempfile 
import threading
import time 
from typing import Any, Callable 
import uuid 

class OutboxError(Exception):
    """Base error for transactional outbox failures."""

class ValidationError(OutboxError):
    """Raised when domain or outbox inputs validation."""

class LeaseLostError(OutboxError):
    """Raised when a worker tries to ack/nack an event it no longer  owns."""

@dataclass(frozen=True)
class OutboxEvent:
    seq: int 
    event_id: str 
    aggregate_type: str 
    aggregate_id: str
    event_type: str 
    payload: dict[str, Any]
    status: str
    attempts: int
    max_attempts: int 
    available_at: float 
    lease_owner: str | None 
    lease_expires_at: float | None 
    last_error: str | None 
    created_at: float 
    sent_at: float | None

@dataclass(frozen=True)
class RelayReport:
    claimed: int 
    sent: int 
    retried: int 
    dead: int 
    lease_lost: int 
    reaped_dead: int 

def _canonical_json(payload: dict[str, Any]) -> str:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

def _require_non_empty(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field} must be a non-empty string")
    return value.strip()

class OutboxStore:
    def __init__(
        self,
        db_path: str = ":memory:",
        *,
        clock: Callable[[], float] = time.time,
        rng: Callable[[], float] = random.random,
        busy_timeout_ms: int = 5000,
    ) -> None:
        self.db_path = db_path 
        self._clock = clock
        self._rng = rng 
        # isolation_level=None gives esplicit BEGIN IMMEDIATE / COMMIT control. 
        self.conn = sqlite3.connect(
            db_path,
            isolation_level=None,
            timeout=busy_timeout_ms / 1000.00,
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        self.conn.execute("PRAGMA synchronous = ON")
        if db_path != ":memory:":
            self.conn.execute("PRAGMA journal_mode = WAL")
            self.conn.execute("PRAGMA synchronous = FULL")
        self._init_schema()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> OutboxStore:
        return self 

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
                status TEXT NOT NULL,
                created_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS outbox (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                aggregate_type TEXT NOT NULL,
                aggregate_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('PENDING', 'IN_FLIGHT', 'SENT', 'DEAD')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
                available_at REAL NOT NULL,
                lease_owner TEXT,
                lease_expires_at REAL,
                last_error TEXT,
                created_at REAL NOT NULL,
                sent_at REAL
            );

            CREATE INDEX IF NOT EXISTS idx_outbox_claimable
                ON outbox (status, available_at, seq);

            CREATE INDEX IF NOT EXISTS idx_outbox_lease
                ON outbox (status, lease_expires_at);

            CREATE TABLE IF NOT EXISTS processed_events (
                consumer_name TEXT NOT NULL,
                event_id TEXT NOT NULL,
                processed_at REAL NOT NULL,
                PRIMARY KEY (consumer_name, event_id)
            );
            """
        )

    def _row_to_event(self, row: sqlite3.Row) -> OutboxEvent:
        return OutboxEvent(
            seq=row["seq"],
            event_id=row["event_id"],
            aggregate_type=row["aggregate_type"],
            aggregate_id=row["aggregate_id"],
            event_type=row["event_type"],
            payload=json.loads(row["payload_json"]),
            status=row["status"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            available_at=row["available_at"],
            lease_owner=row["lease_owner"],
            lease_expires_at=row["lease_expires_at"],
            last_error=row["last_error"],
            created_at=row["created_at"],
            sent_at=row["sent_at"],
        )

    def create_order_with_event(
        self,
        order_id: str,
        customer_id: str,
        amount_cents: int,
        *,
        event_id: str | None = None,
        max_attempts: int = 5,
    ) -> OutboxEvent:
        order_id = _require_non_empty(order_id, "order_id")
        customer_id = _require_non_empty(customer_id, "customer_id")
        if isinstance(amount_cents, bool) or not isinstance(amount_cents, int) or amount_cents <= 0:
            raise ValidationError("amount_cents must be a postive integer")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValidationError("max_attempts must be an integer >= 1")

        eid = _require_non_empty(event_id, "event_id") if event_id is not None else str(uuid.uuid4())
        now = self._clock()
        payload_json = _canonical_json(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "amount_cents": amount_cents,
                "status": "CREATED",
            }
        )

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                """
                INSERT INTO orders (order_id, customer_id, amount_cents, status, created_at)
                VALUES (?, ?, ?, 'CREATED', ?)
                """,
                (order_id, customer_id, amount_cents, now),
            )       
            cur = self.conn.execute(
                """
                INSERT INTO outbox (
                    event_id, aggregate_type, aggregate_id, event_type,
                    payload_json, status, attempts, max_attempts,
                    available_at, created_at
                )
                VALUES (?, 'order', ?, 'order.created', ?, 'PENDING', 0, ?, ?, ?)
                """,
                (eid, order_id, payload_json, max_attempts, now, now),
            )
            row = self.conn.execute("SELECT * FROM outbox WHERE seq = ?", (cur.lastrowid,)).fetchone()
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

        return self._row_to_event(row)

    def get_event(self, seq: int) -> OutboxEvent | None:
        row = self.conn.execute("SELECT * FROM outbox WHERE seq = ?", (seq,)).fetchone()
        return self._row_to_event(row) if row is not None else None
    
    def count_orders(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])

    def count_by_status(self) -> dict[str, int]:
        counts = {"PENDING": 0, "IN_FLIGHT": 0, "SENT": 0, "DEAD": 0}
        for row in self.conn.execute("SELECT status, COUNT(*) AS n FROM outbox GROUP BY status"):
            counts[row["status"]] = int(row["n"])
        return counts
    
    def claim_batch(
        self, 
        worker_id: str,
        *,
        batch_size: int = 10,
        lease_seconds: float = 30.0,
    ) -> tuple[list[OutboxEvent], int]:
        worker_id = _require_non_empty(worker_id, "worker_id")
        if batch_size < 1 or lease_seconds <= 0:
            raise ValidationError("batch_size must be >= 1 and lease_seconds must be > 0")

        now = self._clock()
        lease_until = now + lease_seconds 

        self.conn.execute("BEGIN IMMEDIATE")
        try: 
            # 1) Quarantine expired leases that already spent their final attempt. 
            reaped_cur = self.conn.execute(
                """
                UPDATE outbox
                SET status = 'DEAD',
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error = COALESCE(last_error, 'lease expired after max attempts')
                WHERE status = 'IN_FLIGHT'
                  AND lease_expires_at <= ?
                  AND attempts >= max_attempts
                """,
                (now,),
            )
            reaped_dead = reaped_cur.rowcount

            # 2) Claim due PENDING rows and recoverable expired IN_FLIGHT rows. 
            rows = self.conn.execute(
                """
                SELECT seq FROM outbox
                WHERE (
                    (status = 'PENDING' AND available_at <= ?)
                    OR (status = 'IN_FLIGHT' AND lease_expires_at <= ?)
                )
                  AND attempts < max_attempts
                ORDER BY seq ASC
                LIMIT ?
                """,
                  (now, now, batch_size),
            ).fetchall()

            seqs = [int(r["seq"]) for r in rows]
            claimed: list[OutboxEvent] = []
            if seqs:
                placeholders = ",".join("?" for _ in seqs)
                self.conn.execute(
                    f"""
                    UPDATE outbox
                    SET status = 'IN_FLIGHT',
                        attempts = attempts + 1,
                        lease_owner = ?,
                        lease_expires_at = ?
                    WHERE seq IN ({placeholders})
                    """,
                    [worker_id, lease_until, *seqs],
                )
                updated_rows = self.conn.execute(
                    f"SELECT * FROM outbox WHERE seq IN ({placeholders}) ORDER BY seq ASC",
                    seqs,
                ).fetchall()
                claimed = [self._row_to_event(r) for r in updated_rows]

            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

        return claimed, reaped_dead 

    def mark_sent(self, seq: int, worker_id: str) -> None:
        now = self._clock()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self.conn.execute(
                """
                UPDATE outbox
                SET status = 'SENT',
                    sent_at = ?,
                    lease_owner = NULL,
                    last_error = NULL
                WHERE seq = ? AND status = 'IN_FLIGHT' AND lease_owner = ?
                """,
                (now, seq, worker_id),
            )
            if cur.rowcount != 1:
                raise LeaseLostError(f"worker {worker_id!r} lost lease on seq={seq}")
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise 

    def mark_failed(
        self,
        seq: int,
        worker_id: str,
        error_message: str,
        *,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
    ) -> str: 
        now = self._clock()
        err = error_message[:500]
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                """
                SELECT attempts, max_attempts FROM outbox
                WHERE SEQ = ? AND STATUS = 'IN_FLIGHT' AND lease_owner = ?
                """,
                (seq, worker_id),
            ).fetchone()
            if row is None:
                raise LeaseLostError(f"worker {worker_id!r} lost lease on seq={seq}")

            attempts = int(row["attempts"])
            max_attempts = int(row["max_attempts"])

            if attempts >= max_attempts: 
                new_status = "DEAD"
                self.conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'DEAD',
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        last_error = ?
                    WHERE seq = ? AND status = 'IN_FLIGHT' AND lease_owner = ?
                    """,
                    (err, seq, worker_id),
                )
            else: 
                new_status = "PENDING"
                raw_delay = min(max_delay, base_delay * (2 ** (attempts - 1)))
                jittered = raw_delay * (0.5 + 0.5 * self._rng())
                self.conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'PENDING',
                        available_at = ?,
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        last_error = ?
                    WHERE seq = ? AND status = 'IN_FLIGHT' AND lease_owner = ?
                    """,
                    (now + jittered, err, seq, worker_id),
                )
            
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

        return new_status 

    def replay_dead(self, seq: int) -> None:
        now = self._clock()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self.conn.execute(
                """
                UPDATE outbox
                SET status = 'PENDING',
                    attempts = 0,
                    available_at = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error = NULL
                WHERE seq = ? AND status = 'DEAD'
                """,
                (now, seq),
            )
            if cur.rowcount != 1:
                raise ValidationError(f"seq={seq} is not in DEAD status")
            self.conn.execute("COMMIT")
        except Exception: 
            self.conn.execute("ROLLBACK")
            raise

    def process_idempotently(
        self,
        consumer_name: str,
        event: OutboxEvent,
        handler: Callable[[OutboxEvent], None],
    ) -> bool:
        """Runs handler once per (consumer_name, event.event_id). Returns True if newly processed."""
        consumer_name = _require_non_empty(consumer_name, "consumer_name")
        now = self._clock()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO processed_events (consumer_name, event_id, processed_at)
                VALUES (?, ?, ?)
                """,
                (consumer_name, event.event_id, now),
            )
            if cur.rowcount == 0:
                self.conn.execute("COMMIT")
                return False 
            handler(event)
            self.conn.execute("COMMIT")
            return True 
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

class OutboxRelay: 
    def __init__(
        self,
        store: OutboxStore,
        publisher: Callable[[OutboxEvent], None],
        *,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
    ) -> None:
        self.store = store
        self.publisher = publisher
        self.base_delay = base_delay 
        self.max_delay = max_delay 

    def run_once(
        self,
        worker_id: str,
        *,
        batch_size: int = 10,
        lease_seconds: float = 30.0,
    ) -> RelayReport:
        events, reaped_dead = self.store.claim_batch(
            worker_id,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
        sent = 0 
        retried = 0 
        dead = 0
        lease_lost = 0

        for ev in events:
            try:
                self.publisher(ev)
            except Exception as exc:
                try: 
                    new_status = self.store.mark_failed(
                        ev.seq,
                        worker_id,
                        f"{type(exc).__name__}: {exc}",
                        base_delay=self.base_delay,
                        max_delay=self.max_delay,
                    )
                    if new_status == "DEAD":
                        dead += 1
                    else:
                        retried += 1
                except LeaseLostError:
                    lease_lost += 1
            else:
                try:
                    self.store.mark_sent(ev.seq, worker_id)
                    sent += 1
                except LeaseLostError:
                    lease_lost += 1

        return RelayReport(
            claimed=len(events),
            sent=sent,
            retried=retried,
            dead=dead,
            lease_lost=lease_lost,
            reaped_dead=reaped_dead,
        )

class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start 

    def __call__(self) -> float:
        return self.now 

    def advance(self, seconds: float) -> None:
        self.now += seconds 

def _run_self_tests() -> None:
    # [1] Atomic commit: domain order + outbox row written together
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock, rng=lambda: 1.0) as store:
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
    print("[1] Atomic domain write + outbox insert OK")

    # [2] Atomicity rollback: duplicate event_id leaves neither order nor outbox row
    with OutboxStore(":memory:", clock=clock) as store:
        store.create_order_with_event("ord-1", "cust-1", 1000, event_id="evt-dup")
        try:
            store.create_order_with_event("ord-2", "cust-2", 2000, event_id="evt-dup")
            raise AssertionError("expected IntegrityError on duplicate event_id")
        except sqlite3.IntegrityError:
            pass
        assert store.count_orders() == 1
        assert store.count_by_status()["PENDING"] == 1
    print("[2] Duplicate event_id rollback leaves zero partial rows OK")

    # [3] Claim & mark_sent lifecycle in seq order
    with OutboxStore(":memory:", clock=clock) as store:
        store.create_order_with_event("ord-1", "cust-1", 100, event_id="evt-1")
        store.create_order_with_event("ord-2", "cust-2", 200, event_id="evt-2")
        published: list[str] = []
        relay = OutboxRelay(store, lambda e: published.append(e.event_id))
        rep = relay.run_once("w1", batch_size=1)
        assert rep == RelayReport(claimed=1, sent=1, retried=0, dead=0, lease_lost=0, reaped_dead=0)
        assert published == ["evt-1"]
        rep2 = relay.run_once("w1", batch_size=5)
        assert rep2.sent == 1 and published == ["evt-1", "evt-2"]
        assert store.count_by_status()["SENT"] == 2
    print("[3] FIFO claim & mark_sent lifecycle OK")

    # [4] Transient failure + exponential backoff with deterministic jitter
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock, rng=lambda: 1.0) as store:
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
    print("[4] Transient failure & backoff schedule OK")

    # [5] Poison message quarantine -> DEAD, then operator replay_dead -> SENT
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock, rng=lambda: 1.0) as store:
        ev = store.create_order_with_event("ord-poison", "cust-9", 900, event_id="evt-p", max_attempts=3)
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
    print("[5] Poison-message DEAD quarantine & replay OK")

    # [6] Crash recovery + lease fencing (zombie worker cannot overwrite new owner)
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock) as store:
        ev = store.create_order_with_event("ord-1", "cust-1", 300, event_id="evt-1", max_attempts=3)
        batch1, _ = store.claim_batch("w1", lease_seconds=10.0)
        assert len(batch1) == 1
        clock.advance(10.0)
        batch2, _ = store.claim_batch("w2", lease_seconds=10.0)
        assert len(batch2) == 1 and batch2[0].attempts == 2
        try:
            store.mark_sent(ev.seq, "w1")
            raise AssertionError("expected LeaseLostError for stale worker")
        except LeaseLostError:
            pass
        store.mark_sent(ev.seq, "w2")
        final_ev = store.get_event(ev.seq)
        assert final_ev is not None and final_ev.status == "SENT"
    print("[6] Lease expiry recovery & fencing check OK")

    # [7] Lease-expiry ceiling: crash on final attempt moves directly to DEAD
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock) as store:
        ev = store.create_order_with_event("ord-last", "cust-1", 400, event_id="evt-last", max_attempts=1)
        batch, _ = store.claim_batch("w1", lease_seconds=5.0)
        assert len(batch) == 1 and batch[0].attempts == 1
        clock.advance(5.0)
        batch2, reaped = store.claim_batch("w2", lease_seconds=5.0)
        assert  batch2 == [] and reaped == 1 
        final_ev = store.get_event(ev.seq)
        assert final_ev is not None and final_ev.status == "DEAD" and final_ev.attempts == 1
    print("[7] Final-attempt lease expiryreaped straight tp DEAD OK")

    # [8] Idempotent consumer deduplicates redelivered events
    clock = FakeClock()
    with OutboxStore(":memory:", clock=clock) as store:
        ev = store.create_order_with_event("ord-1", "cust-1", 700, event_id="evt-idem")
        side_effects: list[str] = []
        first = store.process_idempotently("email_service", ev, lambda e: side_effects.append(e.event_id))
        second = store.process_idempotently("email_service", ev, lambda e: side_effects.append(e.event_id))
        other_consumer = store.process_idempotently(
            "billing_service",
            ev,
            lambda e: side_effects.append(f"bill:{e.event_id}"),
        )
        assert first is True and second is False and other_consumer is True
        assert side_effects == ["evt-idem", "bill:evt-idem"]
    print("[8] Idempotent consumer deduplication OK")

    # [9] File reopen + concurrent two-worker claiming (zero double-claims)
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "outbox_test.db")
        with OutboxStore(db_path) as writer:
            for i in range(100):
                writer.create_order_with_event(f"ord-{i}", f"cust-{i % 5}", 100 + i, event_id=f"evt-{i}")

        t0 = time.perf_counter()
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
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        assert not errors, f"worker errors: {errors}"
        all_seqs = claimed_by_worker["w1"] + claimed_by_worker["w2"]
        assert len(all_seqs) == 100 and len(set(all_seqs)) == 100
        with OutboxStore(db_path) as check:
            assert check.count_by_status() == {"PENDING": 0, 'IN_FLIGHT': 0, "SENT": 100, "DEAD": 0}
        print(
            f"[9] File reopen + 2 concurrent workers OK "
            f"(w1={len(claimed_by_worker['w1'])}, w2={len(claimed_by_worker['w2'])}, "
            f"zero dupes, {elapsed_ms:.1}ms)"
        )
    print("transactional_outbox COMMIT 1 OK")

if __name__ == "__main__":
    _run_self_tests()



from collections.abc import Callable 
from dataclasses import dataclass 
from enum import Enum 
import json 
import random 
import sqlite3 
import time 
from typing import Any 

class OutboxError(Exception):
    pass 

class DuplicateOutboxEventError(OutboxError):
    pass

class OutboxLeaseConflictError(OutboxError):
    pass

class OutboxStatus(str, Enum):
    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    PUBLISHED = "PUBLISHED"
    DEAD_LETTER = "DEAD_LETTER"

@dataclass(frozen=True, slots=True)
class OutboxMessage:
    event_id: str
    aggregate_id: str 
    topic: str 
    payload_json: str 
    status: OutboxStatus 
    attempts: int 
    next_retry_at: int 
    lease_owner: str | None 

@dataclass
class RelayBatchMetrics:
    claimed: int = 0
    published: int = 0 
    scheduled_retry: int = 0 
    dead_lettered: int = 0 

class TransactionalOutboxStore:
    def __init__(
        self,
        db_path: str = ":memory:",
        max_attempts: int = 3,
        base_backoff_sec: int = 2,
        lease_duration_sec: int = 30,
        seed: int = 42,
    ) -> None:
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self.max_attempts = max_attempts
        self.base_backoff_sec = base_backoff_sec
        self.lease_duration_sec = lease_duration_sec 
        self._rng = random.Random(seed)
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox_events (
                event_id TEXT PRIMARY KEY,
                aggregate_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_retry_at INTEGER NOT NULL,
                lease_owner TEXT
            )
            """
        )
        self.conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_outbox_poll
            ON outbox_events (status, next_retry_at)
            """
        )
        self.conn.commit()

    def enqueue(
        self, 
        event_id: str,
        aggregate_id: str,
        topic: str,
        payload: dict[str, Any],
        now_ts: int,
    ) -> None:
        payload_json = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        try:
            self.conn.execute(
                """
                INSERT INTO outbox_events (
                    event_id,
                    aggregate_id,
                    topic,
                    payload_json,
                    status, 
                    attempts,
                    next_retry_at,
                    lease_owner
                )
                VALUES (?, ?, ?, ?, ?, 0, ?, NULL)
                """,
                (
                    event_id,
                    aggregate_id,
                    topic, 
                    payload_json,
                    OutboxStatus.PENDING.value,
                    now_ts,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise DuplicateOutboxEventError(f"Duplicate event_id: {event_id}") from exc
        self.conn.commit()

    def compute_jittered_backoff(self, attempt: int) -> int:
        cap = self.base_backoff_sec * (2 ** max(0, attempt - 1))
        return self._rng.randint(1, cap)

    def claim_batch(
        self, 
        worker_id: str,
        now_ts: int,
        batch_size: int = 50,
    ) -> list[OutboxMessage]:
        rows = self.conn.execute(
           """
           SELECT event_id, status
           FROM outbox_events
           WHERE (status = ? AND next_retry_at <= ?)
              OR (status = ? AND next_retry_at <= ?)
            ORDER BY next_retry_at ASC, rowid ASC
            LIMIT ?
            """,
            (
                OutboxStatus.PENDING.value,
                now_ts,
                OutboxStatus.IN_FLIGHT.value,
                now_ts,
                batch_size,
            ),
        ).fetchall()

        claimed: list[OutboxMessage] = []
        lease_expiry = now_ts + self.lease_duration_sec

        for row in rows:
            event_id = str(row["event_id"])
            prev_status = str(row["status"])
            cursor = self.conn.execute(
                """
                UPDATE outbox_events
                SET status = ?, lease_owner = ?, next_retry_at = ?
                WHERE event_id = ? AND status = ? AND next_retry_at <= ?
                """,
                (
                    OutboxStatus.IN_FLIGHT.value,
                    worker_id,
                    lease_expiry,
                    event_id,
                    prev_status,
                    now_ts,
                ),
            )
            if cursor.rowcount == 1:
                claimed.append(self.get_message(event_id))
            
        self.conn.commit()
        return claimed


    def mark_published(self, event_id: str, worker_id: str) -> None:
        cursor = self.conn.execute(
            """
            UPDATE outbox_events
            SET status = ?, lease_owner = NULL
            WHERE event_id = ? AND status = ? AND lease_owner = ?
            """,
            (
                OutboxStatus.PUBLISHED.value,
                event_id,
                OutboxStatus.IN_FLIGHT.value,
                worker_id,
            ),
        )
        self.conn.commit()
        if cursor.rowcount != 1:
            raise OutboxLeaseConflictError(f"Lost lease on {event_id} for {worker_id}")
        
    def record_failure(self, event_id: str, worker_id: str, now_ts: int) -> OutboxStatus:
        row = self.conn.execute(
            """
            SELECT attempts
            FROM outbox_events
            WHERE event_id = ? AND status = ? AND lease_owner = ?
            """,
            (event_id, OutboxStatus.IN_FLIGHT.value, worker_id),
        ).fetchone()
        if row is None:
            raise OutboxLeaseConflictError(f"Lost lease on {event_id} for {worker_id}")

        next_attempt = int(row["attempts"]) + 1
        if next_attempt >= self.max_attempts:
            new_status = OutboxStatus.DEAD_LETTER
            next_retry = now_ts
        else:
            new_status = OutboxStatus.PENDING
            next_retry = now_ts + self.compute_jittered_backoff(next_attempt)

        self.conn.execute(
            """
            UPDATE outbox_events
            SET status = ?, attempts = ?, next_retry_at = ?, lease_owner = NULL
            WHERE event_id = ? AND lease_owner = ?
            """,
            (new_status.value, next_attempt, next_retry, event_id, worker_id),
        )
        self.conn.commit()
        return new_status

    def get_message(self, event_id: str) -> OutboxMessage:
        row = self.conn.execute(
            """
            SELECT
                event_id,
                aggregate_id,
                topic, 
                payload_json,
                status, 
                attempts,
                next_retry_at,
                lease_owner
            FROM outbox_events
            WHERE event_id = ?
            """,
            (event_id,),
        ).fetchone()
        if row is None:
            raise OutboxError(f"Unknown event_id: {event_id}")
        return OutboxMessage(
            event_id=str(row["event_id"]),
            aggregate_id=str(row["aggregate_id"]),
            topic=str(row["topic"]),
            payload_json=str(row["status"]),
            status=OutboxStatus(str(row["status"])),
            attempts=int(row["attempts"]),
            next_retry_at=int(row["next_retry_at"]),
            lease_owner=str(row["lease_owner"]) if row["lease_owner"] is not None else None,
        )

    def dispatch_cycle(
        self, 
        worker_id: str,
        now_ts: int,
        publisher: Callable[[OutboxMessage], bool],
        batch_size: int = 50,
    ) -> RelayBatchMetrics:
       metrics = RelayBatchMetrics()
       batch = self.claim_batch(worker_id=worker_id, now_ts=now_ts, batch_size=batch_size)
       metrics.claimed = len(batch)

       for msg in batch:
            try:
                ok = publisher(msg)
            except Exception:
                ok = False

            if ok:
                self.mark_published(msg.event_id, worker_id)
                metrics.published += 1
            else:
                outcome = self.record_failure(msg.event_id, worker_id, now_ts)
                if outcome == OutboxStatus.DEAD_LETTER:
                    metrics.dead_lettered += 1
                else:
                    metrics.scheduled_retry += 1
        
       return metrics 

if __name__ == "__main__":
    store = TransactionalOutboxStore(
        db_path=":memory:",
        max_attempts=3,
        base_backoff_sec=2,
        lease_duration_sec=30,
        seed=42,
    )
    t0 = 1734000000

    store.enqueue("EVT-101", "TX-101", "payment.settled", {"amount": "1500.00"}, now_ts=t0)
    store.enqueue("EVT-102", "TX-102", "payment.settled", {"amount": "2500.00"}, now_ts=t0)
    store.enqueue("EVT-103", "TX-103", "payment.settled", {"amount": "3500.00"}, now_ts=t0)

    try:
        store.enqueue("EVT-101", "TX-101", "payment.settled", {"amount": "1500.00"}, now_ts=t0)
        raise AssertionError("Expected DuplicateOutboxEventError")
    except DuplicateOutboxEventError:
        pass

    m1 = store.dispatch_cycle(
        worker_id="worker-a",
        now_ts=t0,
        publisher=lambda msg: msg.event_id == "EVT-101",
    )
    assert m1.claimed == 3
    assert m1.published == 1
    assert m1.scheduled_retry == 2
    assert m1.dead_lettered == 0
    assert store.get_message("EVT-101").status == OutboxStatus.PUBLISHED 

    m2 = store.dispatch_cycle(
        worker_id="worker-a",
        now_ts=t0 + 5,
        publisher=lambda msg: msg.event_id == "EVT-103",
    )
    assert m2.claimed == 2
    assert m2.published == 1
    assert m2.scheduled_retry == 1
    assert store.get_message("EVT-103").status == OutboxStatus.PUBLISHED

    m3 = store.dispatch_cycle(
        worker_id="worker-a",
        now_ts=t0 + 15,
        publisher=lambda _: False,
    )
    assert m3.claimed == 1
    assert m3.dead_lettered == 1
    dlq_msg = store.get_message("EVT-102")
    assert dlq_msg.status == OutboxStatus.DEAD_LETTER
    assert dlq_msg.attempts == 3

    store.enqueue("EVT-104", "TX-104", "ledger.posted", {"amount": "900.00"}, now_ts=t0 + 100)
    crashed_batch = store.claim_batch("worker-crashed", now_ts=t0 + 100, batch_size=10)
    assert len(crashed_batch) == 1

    try:
        store.mark_published("EVT-104", "worker-rogue")
        raise AssertionError("Expected OutboxLeaseConflictError")
    except OutboxLeaseConflictError:
        pass

    assert store.claim_batch("worker-healthy", now_ts=t0 + 110, batch_size=10) == []

    m4 = store.dispatch_cycle(
        worker_id="worker-healthy",
        now_ts=t0 + 135,
        publisher=lambda _: True,
    )    
    assert m4.claimed == 1
    assert m4.published == 1
    assert store.get_message("EVT-104").status == OutboxStatus.PUBLISHED

    for i in range(10_000):
        store.enqueue(
            f"EVT-BENCH-{i:05d}",
            f"TX-BENCH-{i:05d}",
            "payment.settled",
            {"seq": i},
            now_ts=t0 + 200,
        )
    
    start = time.perf_counter()
    total_published = 0
    while True:
        batch_res = store.dispatch_cycle(
            worker_id="worker-bench",
            now_ts=t0 + 200,
            publisher=lambda _: True,
            batch_size=500,
        )
        if batch_res.claimed == 0:
            break
        total_published += batch_res.published
    elapsed = time.perf_counter() - start

    assert total_published == 10_000
    assert elapsed < 2.5, f"Outbox relay too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (10k outbox dispatch runtime: {elapsed * 1000:.2f} ms)")

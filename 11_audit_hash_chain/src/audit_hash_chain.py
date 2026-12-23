from __future__ import annotations

import hashlib
import json 
import sqlite3 
import tempfile
import time
from dataclasses import dataclass 
from enum import Enum 
from pathlib import Path 
from typing import Any 

GENESIS_HASH = "0" * 64 
SCHEMA_VERSION = "1"

class TamperReason(str, Enum):
    SEQUENCE_GAP = "SEQUENCE_GAP"
    GENESIS_HASH_MISMATCH = "GENESIS_HASH_MISMATCH"
    PREV_HASH_MISMATCH = "PREV_HASH_MISMATCH"
    ENTRY_HASH_MISMATCH = "ENTRY_HASH_MISMATCH"
    ROW_COUNT_MISMATCH = "ROW_COUNT_MISMATCH"
    CHECKPOINT_HASH_MISMATCH = "CHECKPOINT_HASH_MISMATCH"

class AuditChainError(Exception):
    """Base exception for audit hash chain failures."""

class InvalidAuditEntryError(AuditChainError):
    """Raised when an audit entry fails validation."""

class DuplicateAuditEventError(AuditChainError):
    """"Raised when appending an event_id that already exists."""

class AuditIntegrityError(AuditChainError):
    """Raised when chain verification detects tampering or truncation."""

@dataclass(frozen=True)
class AuditRecord:
    seq: int
    event_id: str 
    actor: str
    action: str 
    resource_id: str 
    payload_json: str 
    timestamp: int 
    prev_hash: str 
    entry_hash: str 

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "event_id": self.event_id,
            "actor": self.actor,
            "action": self.action,
            "resource_id": self.resource_id,
            "payload": json.loads(self.payload_json),
            "timestamp": self.timestamp,
            "prev_hash": self.prev_hash,
            "entry_hash": self.entry_hash,
        }

@dataclass(frozen=True)
class ChainCheckpoint:
    seq: int
    tip_hash: str
    record_count: int

@dataclass(frozen=True)
class VerificationIssue:
    seq: int 
    event_id: str | None
    reason: TamperReason
    expected: str 
    actual: str 
    detail: str 

@dataclass(frozen=True)
class ChainVerificationResult:
    valid: bool
    checked_count: int
    tip_seq: int 
    tip_hash: int 
    issues: tuple[VerificationIssue, ...]
    first_bad_seq: int | None
    elapsed_ms: float 

def canonicalize_payload(payload: dict[str, Any]) -> str:
    if not isinstance(payload, dict):
        raise InvalidAuditEntryError("payload must be a dict")
    try:
        return json.dumps(
            payload,
            separators=(",", ":"),
            sort_keys=True,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise InvalidAuditEntryError(f"payload is not strict JSON: {exc}") from  exc

def compute_entry_hash(
    *,
    seq: int,
    event_id: str,
    actor: str,
    action: str,
    resource_id: str,
    payload_json: str,
    timestamp: int,
    prev_hash: str,
) -> str:
    # JSON preimage avoids delimiter collisions (e.g., actor="a|b", action="c")
    preimage = json.dumps(
        {
            "v": SCHEMA_VERSION,
            "seq": seq,
            "event_id": event_id,
            "actor": actor,
            "action": action,
            "resource_id": resource_id,
            "payload_json": payload_json,
            "timestamp": timestamp,
            "prev_hash": prev_hash,
        },
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(preimage).hexdigest()

class AuditHashChain:
    def __init__(self, db_path: str = ":memory:") -> None:
        # Isolation_level=None lets us manage BEGIN IMMEDIATE explicitly
        self.conn = sqlite3.connect(db_path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self._init_schema()

    def close(self) -> None:
        self.conn.close() 

    def __enter__(self) -> "AuditHashChain":
        return self
    
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS audit_log (
                seq           INTEGR PRIMARY KEY,
                event_id      TEXT    NOT NULL UNIQUE,
                actor         TEXT    NOT NULL,
                action        TEXT    NOT NULL,
                resource_id   TEXT    NOT NULL,
                payload_json  TEXT    NOT NULL,
                timestamp     INTEGER NOT NULL,
                prev_hash     TEXT    NOT NULL,
                entry_hash    TEXT    NOT NULL UNIQUE 
            );

            CREATE TRIGGER IF NOT EXISTS trg_audit_no_update
            BEFORE UPDATE ON audit_log
            BEGIN
                SELECT RAISE(ABORT, 'audit_log is append-only: UPDATE forbidden');
            END;

            CREATE TRIGGER IF NOT EXISTS trg_audit_no_delete
            BEFORE DELETE ON audit_log
            BEGIN
                SELECT RAISE(ABORT, 'audit_log is append-only: DELETE forbidden');
            END;
            """
        )

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> AuditRecord:
        return AuditRecord(
            seq=int(row["seq"]),
            event_id=str(row["event_id"]),
            actor=str(row["actor"]),
            action=str(row["action"]),
            resource_id=str(row["resource_id"]),
            payload_json=str(row["payload_json"]),
            timestamp=int(row["timestamp"]),
            prev_hash=str(row["prev_hash"]),
            entry_hash=str(row["entry_hash"]),
        )

    @staticmethod
    def _validate_non_empty(name: str, value: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise InvalidAuditEntryError(f"{name} must be a non-empty string")

    def append(
        self,
        *,
        event_id: str,
        actor: str,
        action: str,
        resource_id: str,
        payload: dict[str, Any],
        timestamp: int,
    ) -> AuditRecord:
        self._validate_non_empty("event_id", event_id)
        self._validate_non_empty("actor", actor)
        self._validate_non_empty("action", action)
        self._validate_non_empty("resource_id", resource_id)
        # Reject bool because isinstance(True, int) is True in Python
        if isinstance(timestamp, bool) or not isinstance(timestamp, int):
            raise InvalidAuditEntryError("timestamp must be an integer")
        payload_json = canonicalize_payload(payload)

        self.conn.execute("Begin IMMEDIATE")
        try:
            tip = self.conn.execute(
                "SELECT seq, entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            if tip is None:
                seq = 1
                prev_hash = GENESIS_HASH 
            else:
                seq = int(tip["seq"]) + 1
                prev_hash = str(tip["entry_hash"])

            entry_hash = compute_entry_hash(
                seq=seq,
                event_id=event_id,
                actor=actor,
                action=action,
                resource_id=resource_id,
                payload_json=payload_json,
                timestamp=timestamp,
                prev_hash=prev_hash,
            )

            self.conn.execute(
                """
                INSERT INTO audit_log (
                    seq, event_id, actor, action, resource_id,
                    payload_json, timestamp, prev_hash, entry_hash
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    seq,
                    event_id,
                    actor,
                    action,
                    resource_id,
                    payload_json,
                    timestamp,
                    prev_hash,
                    entry_hash,
                ),
            )
            self.conn.execute("COMMIT")
        except sqlite3.IntegrityError as exc:
            self.conn.execute("ROLLBACK")
            if "event_id" in str(exc):
                raise DuplicateAuditEventError(
                    f"Duplicate event_id: {event_id}"
                ) from exc 
            raise AuditChainError(f"Database integrity error: {exc}") from exc
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

        return AuditRecord(
            seq=seq,
            event_id=event_id,
            actor=actor,
            action=action,
            resource_id=resource_id,
            payload_json=payload_json,
            timestamp=timestamp,
            prev_hash=prev_hash,
            entry_hash=entry_hash,
        )

    def get_record(self, seq: int) -> AuditRecord | None:
        row = self.conn.execute(
            "SELECT * FROM audit_log WHERE seq = ?", (seq,)
        ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def get_by_event_id(self, event_id: str) -> AuditRecord | None:
        row = self.conn.execute(
            "SELECT * FROM audit_log WHERE event_id = ?", (event_id,)
        ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def get_records(self, start_seq: int = 1, limit: int = 100) -> list[AuditRecord]:
        rows = self.conn.execute(
            "SELECT * FROM audit_log WHERE seq >= ? ORDER BY seq ASC LIMIT ?",
            (start_seq, limit),
        ).fetchall()
        return [self._row_to_record(r) for r in rows]

    def get_checkpoint(self) -> ChainCheckpoint:
        count = int(
            self.conn.execute("SELECT COUNT(*) AS c FROM audit_log").fetchone()["c"]
        )
        tip = self.conn.execute(
            "SELECT seq, entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if tip is None:
            return ChainCheckpoint(seq=0, tip_hash=GENESIS_HASH, record_count=0)
        return ChainCheckpoint(
            seq=int(tip["seq"]),
            tip_hash=str(tip["entry_hash"]),
            record_count=count,
        )

    def verify_chain(
        self,
        checkpoint: ChainCheckpoint | None = None,
        *,
        stop_on_first: bool = False,
    ) -> ChainVerificationResult:
        start = time.perf_counter()
        issues: list[VerificationIssue] = []
        expected_seq = 1
        expected_prev_hash = GENESIS_HASH 
        checked = 0
        last_seq = 0
        last_hash = GENESIS_HASH
        checkpoint_seen = False 

        cursor = self.conn.execute("SELECT * FROM audit_log ORDER BY seq ASC")
        for row in cursor:
            rec = self._row_to_record(row)
            checked += 1

            # 1. Check monotonic sequnece (detects deletions, gaps, or non-1 start)
            if rec.seq != expected_seq:
                issues.append(
                    VerificationIssue(
                        seq=rec.seq,
                        event_id=rec.event_id,
                        reason=TamperReason.SEQUENCE_GAP,
                        expected=str(expected_seq),
                        actual=str(rec.seq),
                        detail=f"Expected seq {expected_seq}, found {rec.seq} (missing/reordered row)",
                    )
                )
                if stop_on_first:
                    break

            # 2. Check backward hash link (genesis vs previous stored entry_hash)
            if rec.prev_hash != expected_prev_hash:
                reason = (
                    TamperReason.GENESIS_HASH_MISMATCH
                    if checked == 1
                    else TamperReason.PREV_HASH_MISMATCH
                )
                issues.append(
                    VerificationIssue(
                        seq=rec.seq,
                        event_id=rec.event_id,
                        reason=reason,
                        expected=expected_prev_hash,
                        actual=rec.prev_hash,
                        detail=f"Broken chain link at seq {rec.seq}",
                    )
                )
                if stop_on_first:
                    break

            # 3. Recompute SHA-256 over canonical fields + stored prev_hash
            recomputed = compute_entry_hash(
                seq=rec.seq,
                event_id=rec.event_id,
                actor=rec.actor,
                action=rec.action,
                resource_id=rec.resource_id,
                payload_json=rec.payload_json,
                timestamp=rec.timestamp,
                prev_hash=rec.prev_hash,
            )
            if recomputed != rec.entry_hash:
                issues.append(
                    VerificationIssue(
                        seq=rec.seq,
                        event_id=rec.event_id,
                        reason=TamperReason.ENTRY_HASH_MISMATCH,
                        expected=recomputed,
                        actual=rec.entry_hash,
                        detail=f"Record content tampered at seq {rec.seq} ({rec.event_id})",
                    )
                )
                if stop_on_first:
                    break

            # 4. Anchor check allows valid appends *after* the checkpoint
            if checkpoint is not None and rec.seq == checkpoint.seq:
                checkpoint_seen = True
                if rec.entry_hash != checkpoint.tip_hash:
                    issues.append(
                        VerificationIssue(
                            seq=rec.seq,
                            event_id=rec.event_id,
                            reason=TamperReason.CHECKPOINT_HASH_MISMATCH,
                            expected=checkpoint.tip_hash,
                            actual=rec.entry_hash,
                            detail=f"History rewritten at anchored checkpoint seq {checkpoint.seq}",
                        )
                    )
                    if stop_on_first:
                        break

            # Advance relative to this row so downstream valid rows don't cascade
            expected_seq = rec.seq + 1
            expected_prev_hash = rec.entry_hash
            last_seq = rec.seq
            last_hash = rec.entry_hash 

        # 5. Detect tail truncation or empty-log rewrite against anchored checkpoint
        if checkpoint is not None and not (stop_on_first and issues):
            if checkpoint.seq == 0:
                if checkpoint.tip_hash != GENESIS_HASH or checkpoint.record_count != 0:
                    issues.append(
                        VerificationIssue(
                            seq=0,
                            event_id=None,
                            reason=TamperReason.CHECKPOINT_HASH_MISMATCH,
                            expected=GENESIS_HASH,
                            actual=checkpoint.tip_hash,
                            detail="Empty-log checkpoint does not match genesis hash",
                        )
                    )
            else:
                if checked < checkpoint.record_count or last_seq < checkpoint.seq:
                    issues.append(
                        VerificationIssue(
                            seq=checkpoint.seq,
                            event_id=None,
                            reason=TamperReason.ROW_COUNT_MISMATCH,
                            expected=str(checkpoint.record_count),
                            actual=str(checked),
                            detail=(
                                f"Log truncated: checkpoint expects seq {checkpoint.seq} "
                                f"({checkpoint.record_count} rows), found {checked} rows"
                            ),
                        )
                    )
                elif not checkpoint_seen:
                    issues.append(
                        VerificationIssue(
                            seq=checkpoint.seq,
                            event_id=None,
                            reason=TamperReason.CHECKPOINT_HASH_MISMATCH,
                            expected=checkpoint.tip_hash,
                            actual="MISSING",
                            detail=f"Anchored checkpoint seq {checkpoint.seq} is missing",
                        )
                    )

        elapsed_ms = (time.perf_counter() - start) * 1000
        first_bad_seq = issues[0].seq if issues else None
        return ChainVerificationResult(
            valid=len(issues) == 0,
            checked_count=checked,
            tip_seq=last_seq,
            tip_hash=last_hash,
            issues=tuple(issues),
            first_bad_seq=first_bad_seq,
            elapsed_ms=elapsed_ms,
        )

    def assert_integrity(
        self, checkpoint: ChainCheckpoint | None = None 
    ) -> ChainVerificationResult:
        res = self.verify_chain(checkpoint=checkpoint)
        if not res.valid:
            first = res.issues[0]
            raise AuditIntegrityError(
                f"Chain integrity failed at seq {first.seq}: "
                f"{first.reason.value} - {first.detail}" 
            )
        return res

def _drop_triggers(conn: sqlite3.Connection) -> None:
    conn.execute("DROP TRIGGER IF EXISTS trg_audit_no_update")
    conn.execute("DROP TRIGGER IF EXISTS trg_audit_no_delete")

def _seed_three(chain: AuditHashChain, t0: int) -> list[AuditRecord]:
    return [
        chain.append(
            event_id="AUD-001",
            actor="svc-ledger",
            action="account.created",
            resource_id="alice",
            payload={"currency": "KES", "initial_minor": 100_000},
            timestamp=t0,
        ),
        chain.append(
            event_id="AUD-002",
            actor="svc-ledger",
            action="transfer.settled",
            resource_id="TX-0001",
            payload={"from": "alice", "to": "bob", "amount_minor": 15_000},
            timestamp=t0 + 5,
        ),
        chain.append(
            event_id="AUD-003",
            actor="svc-webhook",
            action="webhook.delivered",
            resource_id="EVT-TX-0001",
            payload={"status_code": 200, "attempt": 1},
            timestamp=t0 + 7,
        ),
    ]

if __name__ == "__main__":
    t0 = 1_766_140_000

    # [1] Append + genesis linkage + checkpoint + valid post-checkpoint append
    with AuditHashChain() as chain:
        recs = _seed_three(chain, t0)
        assert recs[0].seq == 1 and recs[0].prev_hash == GENESIS_HASH 
        assert recs[1].prev_hash == recs[0].entry_hash
        assert recs[2].prev_hash == recs[1].entry_hash
        cp = chain.get_checkpoint()
        assert cp.seq == 3 and cp.record_count == 3
        v = chain.assert_integrity(checkpoint=cp)
        assert v.valid and v.checked_count == 3

        # Appending after checkpoint must still pass verification against cp
        chain.append(
            event_id="AUD-004",
            actor="admin",
            action="policy.reviewed",
            resource_id="POL-9",
            payload={"approved": True},
            timestamp=t0 + 10,
        )
        assert chain.assert_integrity(checkpoint=cp).checked_count == 4
    print("[1] Append, genesis link, checkpoint & post-checkpoint append OK")

    # [2] Validation & duplicate event_id guardrails
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        for bad_kwargs in (
            dict(event_id="DUP", actor="", action="x", resource_id="r", payload={}, timestamp=t0),
            dict(event_id="BAD-TS", actor="a", action="x", resource_id="r", payload={}, timestamp=True),
            dict(event_id="BAD-NAN", actor="a", action="x", resource_id="r", payload={"x": float("nan")}, timestamp=t0),
        ):
            try:
                chain.append(**bad_kwargs)
                raise AssertionError(f"Expected InvalidAuditEntryError for {bad_kwargs}")
            except InvalidAuditEntryError:
                pass

        try:
            chain.append(event_id="AUD-001", actor="a", action="x", resource_id="r", payload={}, timestamp=t0)
            raise AssertionError("Expected DuplicateAuditEventError")
        except DuplicateAuditEventError:
            pass
    print("[2] Validate & duplicate event_id guardrails OK")

    # [3] SQLite triggers enforce append-only storage
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        try:
            chain.conn.execute("UPDATE audit_log SET actor='mallory' WHERE seq=2")
            raise AssertionError("Expected trigger abort on UPDATE")
        except sqlite3.IntegrityError:
            pass
        try:
            chain.conn.execute("DELETE FROM audit_log WHERE seq=2")
            raise AssertionError("Expected trigger abort on DELETE")
        except sqlite3.IntegrityError:
            pass
    print("[3] Append-only SQLite UPDATE/DELETE triggers OK")

    # [4] Tamper A: in-place payload edit pinpoints seq 2 only (no false cascade)
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        _drop_triggers(chain.conn)
        chain.conn.execute(
            "UPDATE audit_log SET payload_json=? WHERE seq=2",
            ('{"amount_minor":1}',),
        )
        res = chain.verify_chain()
        assert not res.valid and res.first_bad_seq == 2
        assert len(res.issues) == 1
        assert res.issues[0].reason == TamperReason.ENTRY_HASH_MISMATCH
    print("[4] Tamper A (in-place edit pinpointed at seq 2, no cascade) OK")

    # [5] Tamper B: attacker edits seq 2 AND recomputes seq 2's entry_hash
    with AuditHashChain() as chain:
        recs = _seed_three(chain, t0)
        _drop_triggers(chain.conn)
        new_payload = '{"amount_minor":1,"from":"alice","to":"bob"}'
        forged_h = compute_entry_hash(
            seq=2,
            event_id=recs[1].event_id,
            actor=recs[1].actor,
            action=recs[1].action,
            resource_id=recs[1].resource_id,
            payload_json=new_payload,
            timestamp=recs[1].timestamp,
            prev_hash=recs[1].prev_hash,
        )
        chain.conn.execute(
            "UPDATE audit_log SET payload_json=?, entry_hash=? WHERE seq=2",
            (new_payload, forged_h),
        )
        res = chain.verify_chain()
        assert not res.valid and res.first_bad_seq == 3
        assert len(res.issues) == 1
        assert res.issues[0].reason == TamperReason.PREV_HASH_MISMATCH
    print("[5] Tamper B (rehashed row 2 caught at seq 3 PREV_HASH_MISMATCH) OK")

    # 6 Tamper C: deleted middle row (seq 2 removed)
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        _drop_triggers(chain.conn)
        chain.conn.execute("DELETE FROM audit_log WHERE seq=2")
        res = chain.verify_chain()
        reasons = {i.reason for i in res.issues}
        assert not res.valid and res.first_bad_seq == 3
        assert TamperReason.SEQUENCE_GAP in reasons
        assert TamperReason.PREV_HASH_MISMATCH in reasons
    print("[6] Tamper C (deleted middle row detected at seq 3) OK")

    # [7] Tamper D: reordered rows (seq 2 and seq 3 swapped)
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        _drop_triggers(chain.conn)
        chain.conn.execute("UPDATE audit_log SET seq=99 WHERE seq=2")
        chain.conn.execute("UPDATE audit_log SET seq=2 WHERE seq=3")
        chain.conn.execute("UPDATE audit_log SET seq=3 WHERE seq=99")
        res = chain.verify_chain()
        assert not res.valid and res.first_bad_seq == 2
        assert any(i.reason == TamperReason.PREV_HASH_MISMATCH for i in res.issues)
        assert any(i.reason == TamperReason.ENTRY_HASH_MISMATCH for i in res.issues)
    print("[7] Tamper D (reordered rows detected at seq 2) OK")

    # [8] Tamper E: genesis row prev_hash altered
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        _drop_triggers(chain.conn)
        chain.conn.execute(
            "UPDATE audit_log SET prev_hash=? WHERE seq=1",("f" * 64,)
        )
        res = chain.verify_chain()
        assert not res.valid and res.first_bad_seq == 1
        assert res.issues[0].reason == TamperReason.GENESIS_HASH_MISMATCH
    print("[8] Tamper E (altered genesis prev_hash detected) OK")

    # [9] Tamper F: tail truncation & full-chain rewrite caught by checkpoint
    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        cp = chain.get_checkpoint()
        _drop_triggers(chain.conn)
        chain.conn.execute("DELETE FROM audit_log WHERE seq=3")
        res_trunc = chain.verify_chain(checkpoint=cp)
        assert not res_trunc.valid
        assert res_trunc.issues[0].reason == TamperReason.ROW_COUNT_MISMATCH

    with AuditHashChain() as chain:
        _seed_three(chain, t0)
        cp = chain.get_checkpoint()
        _drop_triggers(chain.conn)
        chain.conn.execute("DELETE FROM audit_log")
        # Rebuild a completely valid-looking fake history of 3 rows
        for idx in (1, 2, 3):
            chain.append(
                event_id=f"FAKE-{idx}",
                actor="mallory",
                action="clean",
                resource_id="x",
                payload={"i": idx},
                timestamp=t0 + idx, 
            )
        assert chain.verify_chain().valid is True
        res_rewrite = chain.verify_chain(checkpoint=cp)
        assert not res_rewrite.valid 
        assert any(
            i.reason == TamperReason.CHECKPOINT_HASH_MISMATCH 
            for i in res_rewrite.issues 
        )
    print("[9] Tamper F (tail truncation & full rewrite caught by checkpoint) OK")

    # [10] Delimiter-collision resistance 
    h1 = compute_entry_hash(
        seq=1, event_id="E1", actor="a|b", action="b|c",
        resource_id="r", payload_json="{}",timestamp=t0, prev_hash=GENESIS_HASH,
    )
    h2 = compute_entry_hash(
        seq=1, event_id="E1", actor="a", action="c",
        resource_id="r", payload_json="{}", timestamp=t0, prev_hash=GENESIS_HASH,
    )
    assert h1 != h2
    print("[10] Delimiter-collision resistance OK")

    # [11] Durable file-backed reopen + 1,000-record append & verify benchmark
    with tempfile.TemporaryDirectory() as tmp:
        db_file = str(Path(tmp) / "audit.db")
        t_append = time.perf_counter()
        with AuditHashChain(db_file) as chain:
            for i in range(1, 1001):
                chain.append(
                    event_id=f"EVT-{i:05d}",
                    actor="bench-worker",
                    action="record.written",
                    resource_id=f"RES-{i:05d}",
                    payload={"seq": i, "ok": True},
                    timestamp=t0 + i,
                )
            saved_cp = chain.get_checkpoint()
        append_ms = (time.perf_counter() - t_append) * 1000

        with AuditHashChain(db_file) as reopened:
            res = reopened.assert_integrity(checkpoint=saved_cp)
            assert res.checked_count == 1000
            assert reopened.get_by_event_id("EVT-00500").seq == 500
        
    print(
        f"[11] File reopen + 1,000 rows OK "
        f"(append={append_ms:.1f}ms, verify={res.elapsed_ms:.1f}ms)"
    )
    print("audit_hash_chain COMMIT 1 OK")
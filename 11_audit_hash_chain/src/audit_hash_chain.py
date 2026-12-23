from __future__ import annotations

import hashlib
import json 
import sqlite3 
import time
from dataclasses import dataclass 
from enum import Enum 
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

from __future__ import annotations

import sqlite3
import time 
import uuid 
from contextlib import contextmanager 
from dataclasses import dataclass
from pathlib import Path 
from typing import Callable, Iterator, Optional, Union 

class LeaseLockError(Exception):
    """Base exception for all lease lock manager errors."""

class LockAlreadyHeldError(LeaseLockError):
    """Raised when a resource lease is actively held by another owner."""

class StaleFenceError(LeaseLockError):
    """Raised when an operation presents an expired or superseded fencing token."""

class InvalidLeaseError(LeaseLockError):
    """Raised for invalid lease arguments such as empty keys or non-positive TTLs."""

@dataclass(frozen=True)
class LeaseRecord:
    """Immutable snapshot of a resourcelease row."""

    resource_key: str
    owner_id: str 
    fencing_token: int 
    acquired_at: float 
    expires_at: float 
    renew_count: int 

@dataclass(frozen=True)
class AcquireResult:
    """Outcome of a lease acquisition attempt."""

    acquired: bool
    lease: Optional[LeaseRecord]
    reason: str

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS lease_sequences (
    resource_key TEXT PRIMARY KEY,
    last_token   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS leases (
    resource_key  TEXT PRIMARY KEY,
    owner_id      TEXT NOT NULL,
    fencing_token INTEGER NOT NULL,
    acquired_at   REAL NOT NULL,
    expires_at    REAL NOT NULL,
    renew_count   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_lease_expires_at
   ON leases (expires_at);
"""

class LeaseLockManager:
    def __init__(
        self,
        db_path: Union[str, Path],
        *,
        default_ttl_seconds: float = 30.0,
        busy_timeout_ms: int = 5000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        raw_path = str(db_path)
        if not raw_path or raw_path == ":memory:":
            raise InvalidLeaseError(
                "db_path must be a filesystem path (':memory:' creates isolated connections)"
            )
        if default_ttl_seconds <= 0:
            raise InvalidLeaseError("default_ttl_seconds must be greater than 0")
        if busy_timeout_ms < 0:
            raise InvalidLeaseError("busy_timeout_ms cannot be negative")

        self.db_path = raw_path
        self.default_ttl_seconds = float(default_ttl_seconds)
        self.busy_timeout_ms = busy_timeout_ms
        self._clock = clock 
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn =sqlite3.connect(
            self.db_path,
            timeout=max(self.busy_timeout_ms / 1000.0, 0.1),
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute(f"PRAGMA journal_mode = WAL")
        conn.execute(f"PRAGMA foreign_keys = ON")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_SQL)
        finally:
            conn.close()

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @staticmethod
    def _validate_resource_and_owner(
        resource_key: str, owner_id: str 
    ) -> tuple[str, str]:
        if not resource_key or not resource_key.strip():
            raise InvalidLeaseError("resource_key must be a non-empty string")
        if not owner_id or not owner_id.strip():
            raise InvalidLeaseError("owner_id must be a non-empty string")
        return resource_key.strip(), owner_id.strip()

    def _resolve_ttl(self, ttl_seconds: Optional[float]) -> float:
        ttl = self.default_ttl_seconds if ttl_seconds is None else float(ttl_seconds)
        if ttl <= 0:
            raise InvalidLeaseError("ttl_seconds must be greater than 0")
        return ttl 

    @staticmethod
    def _next_token(conn: sqlite3.Connection, resource_key: str) -> int:
        row = conn.execute(
            "SELECT last_token FROM lease_sequences WHERE resource_key = ?",
            (resource_key,),
        ).fetchone()
        if row is None:
            next_val = 1
            conn.execute(
                "INSERT INTO lease_sequences (resource_key, last_token) VALUES (?, ?)",
                (resource_key, next_val),
            )
            return next_val 

        next_val = int(row["last_token"]) + 1
        conn.execute(
            "UPDATE lease_sequences SET last_token = ? WHERE resource_key = ?",
            (next_val, resource_key),
        )
        return next_val 

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> LeaseRecord:
        return LeaseRecord(
            resource_key=str(row["resource_key"]),
            owner_id=str(row["owner_id"]),
            fencing_token=int(row["fencing_token"]),
            acquired_at=float(row["acquired_at"]),
            expires_at=float(row["expires_at"]),
            renew_count=int(row["renew_count"]),
        )

    @staticmethod
    def generate_owner_id(prefix: str = "worker") -> str:
        """Create a unique owner identifier for a lock-holding worker instance."""
        clean_prefix = prefix.strip() or "worker"
        return f"{clean_prefix}-{uuid.uuid4().hex[:12]}"

    def acquire(
        self,
        resource_key: str,
        owner_id: str,
        *,
        ttl_seconds: Optional[float] = None,
        raise_if_held: bool = False,
    ) -> AcquireResult:
        
        key, owner = self._validate_resource_and_owner(resource_key, owner_id)
        ttl = self._resolve_ttl(ttl_seconds)

        with self._immediate_tx() as conn:
            now = float(self._clock())
            row = conn.execute(
                "SELECT * FROM leases WHERE resource_key = ?",
                (key,),
            ).fetchone()

            if row is not None and float(row["expires_at"]) > now:
                existing = self._row_to_record(row)
                if raise_if_held:
                    raise LockAlreadyHeldError(
                        f"Resource '{key}' is held by '{existing.owner_id}' "
                        f"until {existing.expires_at}"
                    )
                return AcquireResult(
                    acquired=False,
                    lease=existing,
                    reason="already_held",
                )
            token = self._next_token(conn, key)
            expires_at = now + ttl 

            if row is None:
                conn.execute(
                    """
                    INSERT INTO leases (
                        resource_key, owner_id, fencing_token,
                        acquired_at, expires_at, renew_count
                    ) VALUES (?, ?, ?, ?, ?, 0)
                    """,
                    (key, owner, token, now, expires_at),
                )
                reason = "acquired"
            else:
                conn.execute(
                    """
                    UPDATE leases
                    SET owner_id = ?,
                        fencing_token = ?,
                        acquired_at = ?,
                        expires_at = ?,
                        renew_count = 0
                    WHERE resource_key = ?
                    """,
                    (owner, token, now, expires_at, key),
                )
                reason = "taken_over_expired"
            
            record = LeaseRecord(
                resource_key=key,
                owner_id=owner,
                fencing_token=token,
                acquired_at=now,
                expires_at=expires_at,
                renew_count=0,
            )
            return AcquireResult(acquired=True, lease=record, reason=reason)

    def get_lease(self, resource_key: str) -> Optional[LeaseRecord]:
        """Return the current lease row (even if expired), or None if absent."""
        if not resource_key or not resource_key.strip():
            raise InvalidLeaseError("resource_key must be a non-empty string")
        key = resource_key.strip()

        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM leases WHERE resource_key = ?",
                (key,),
            ).fetchone()
            return None if row is None else self._row_to_record(row)
        finally:
            conn.close()

    @staticmethod
    def _validate_token(fencing_token: int) -> int:
        if (
            isinstance(fencing_token, bool)
            or not isinstance(fencing_token, int)
            or fencing_token <= 0
        ):
            raise InvalidLeaseError("fencing_token must be a positive integer")
        return fencing_token 

    @staticmethod
    def _assert_active_fence(
        row: Optional[sqlite3.Row],
        key: str,
        owner: str,
        token: int,
        now: float,
    ) -> LeaseRecord:
        if row is None:
            raise StaleFenceError(f"No active lease for resource '{key}'")
        record = LeaseLockManager._row_to_record(row)
        if record.expires_at <= now:
            raise StaleFenceError(
                f"Lease for '{key}' expired at {record.expires_at} (now={now})"
            )
        if record.owner_id != owner or record.fencing_token != token:
            raise StaleFenceError(
                f"Fence mismatch for '{key}': expected owner='{record.owner_id}', "
                f"token={record.fencing_token}; got owner='{owner}', token={token}"
            )
        return record

    def verify_fence(
        self,
        resource_key: str,
        owner_id: str,
        fencing_token: int,
    ) -> LeaseRecord:
        """Confirm that owner_id still holds an unexpired lease at fencing_token."""
        key, owner = self._validate_resource_and_owner(resource_key, owner_id)
        token = self._validate_token(fencing_token)

        conn = self._connect()
        try:
            now = float(self._clock())
            row = conn.execute(
                "SELECT * FROM leases WHERE resource_key = ?",
                (key,),
            ).fetchone()
            return self._assert_active_fence(row, key, owner, token, now)
        finally:
            conn.close()

    def renew(
        self,
        resource_key: str,
        owner_id: str,
        fencing_token: int,
        *,
        ttl_seconds: Optional[float] = None,
    ) -> LeaseRecord:
        """Extend an active lease's expiry without changing its fencing token."""
        key, owner = self._validate_resource_and_owner(resource_key, owner_id)
        token = self._validate_token(fencing_token)
        ttl = self._resolve_ttl(ttl_seconds)

        with self._immediate_tx() as conn:
            now = float(self._clock())
            row = conn.execute(
                "SELECT * FROM leases WHERE resource_key = ?",
                (key,),
            ).fetchone()
            current = self._assert_active_fence(row, key, owner, token, now)

            new_expires_at = now + ttl
            new_renew_count = current.renew_count + 1
            conn.execute(
                """
                UPDATE leases
                SET expires_at = ?,
                    renew_count = ?
                WHERE resource_key = ?
                  AND owner_id = ?
                  AND fencing_token = ?
                """,
                (new_expires_at, new_renew_count, key, owner, token),
            )
            return LeaseRecord(
                resource_key=key,
                owner_id=owner,
                fencing_token=token,
                acquired_at=current.acquired_at,
                expires_at=new_expires_at,
                renew_count=new_renew_count,
            )

    def release(
        self,
        resource_key: str,
        owner_id: str,
        fencing_token: int,
        *,
        strict: bool = False,
    ) -> bool:
        """Release an active lease while preserving its sequence counter.

        Returns True if the lease was deleted. If missing, expired. or superseded,
        returns False unless ``strict=True`` (which raises StaleFenceError).
        """

        key, owner = self._validate_resource_and_owner(resource_key, owner_id)
        token = self._validate_token(fencing_token)

        with self._immediate_tx() as conn:
            now = float(self._clock())
            row = conn.execute(
                "SELECT * FROM leases WHERE resource_key = ?",
                (key,),
            ).fetchone()
            try:
                self._assert_active_fence(row, key, owner, token, now)
            except StaleFenceError:
                if strict:
                    raise
                return False

            conn.execute(
                """
                DELETE FROM leases
                WHERE resource_key = ?
                  AND owner_id = ?
                  AND fencing_token = ?  
                """,
                (key, owner, token),
            )
            return True

    def purge_expired(self, *, grace_seconds: float = 0.0) -> int:
        """Delete lease rows expired at least ``grace_seconds`` ago.

        Leaves ``lease_sequences`` intact so future tokens stay strictly increasing.
        """
        if grace_seconds < 0:
            raise InvalidLeaseError("grace_seconds cannot be negative")

        with self._immediate_tx() as conn:
            cutoff = float(self._clock()) - float(grace_seconds)
            cursor = conn.execute(
                "DELETE FROM leases WHERE expires_at <= ?",
                (cutoff,),
            )
            return int(cursor.rowcount)

"""HTTP Idempotency-Key engine backed by SQLite with fencing tokens."""

from __future__ import annotations

from collections.abc import Callable 
from dataclasses import dataclass 
import hashlib 
import json 
import sqlite3 
import threading 
import time 
from typing import Any 

STATUS_IN_PROGRESS = "IN_PROGRESS"
STATUS_COMPLETED = "COMPLETED"

OUTCOME_ACQUIRED = "ACQUIRED"
OUTCOME_REPLAY = "REPLAY"
OUTCOME_IN_PROGRESS = "IN_PROGRESS"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope            TEXT    NOT NULL,
    idempotency_key  TEXT    NOT NULL,
    request_hash     TEXT    NOT NULL,
    status           TEXT    NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    lock_owner       TEXT,
    fence_token      INTEGER NOT NULL CHECK (fence_token >= 1),
    lock_expires_at  REAL,
    attempts         INTEGER NOT NULL DEFAULT 1 CHECK (attempts >= 1),
    response_status  INTEGER,
    response_body    TEXT,
    response_headers TEXT,
    created_at       REAL    NOT NULL,
    updated_at       REAL    NOT NULL,
    expires_at       REAL    NOT NULL,
    PRIMARY KEY (scope, idempotency_key),
    CHECK (
        (
            status = 'IN_PROGRESS'
            AND lock_owner IS NOT NULL
            AND lock_expires_at IS NOT NULL
        )
        OR (
            status = 'COMPLETED'
            AND response_status IS NOT NULL 
            AND response_body IS NOT NULL
            AND response_headers IS NOT NULL
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_idempotency_expires_at
    ON idempotency_keys (expires_at);

CREATE INDEX IF NOT EXISTS idx_idempotency_stale_locks
    ON idempotency_keys (status, lock_expires_at)
    WHERE status = 'IN_PROGRESS';
"""

class IdempotencyError(Exception):
    """Base exception for idempotency store failures."""

class IdempotencyMismatchError(IdempotencyError):
    """Raised when an existing key is reused with a different request (HTTP 422)."""

class StaleLockError(IdempotencyError):
    """Raised when completing/aborting with an outdate owner or fencing token."""

@dataclass(frozen=True)
class CachedResponse:
    status_code: int
    body: str 
    headers: dict[str, str]

@dataclass(frozen=True)
class IdempotencyRecord:
    scope: str
    idempotency_key: str 
    request_hash: str 
    status: str 
    lock_owner: str | None
    fence_token: int 
    lock_expires_at: float | None
    attempts: int 
    response: CachedResponse | None
    created_at: float 
    updated_at: float 
    expires_at: float 

@dataclass(frozen=True)
class AcquireResult: 
    outcome: str # "ACQUIRED" | "REPLAY" | "IN_PROGRESS"
    scope: str 
    idempotency_key: str 
    request_hash: str 
    fence_token: int | None 
    recovered: bool 
    attempts: int 
    response: CachedResponse | None = None
    retry_after: float | None = None 

def fingerprint_request(method: str, path: str, body: Any = None) -> str:
    """Return a canonical SHA-256 hex digest for an HTTP request."""
    norm_method = method.strip().upper()
    norm_path = path.strip()
    if not norm_method:
        raise ValueError("method must not be empty")
    if not norm_path:
        raise ValueError("path must not be empty")

    canonical = {
        "method": norm_method,
        "path": norm_path,
        "body": body,
    }
    encoded = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

class IdempotencyKeyStore:
    """SQLite-backed HTTP Idempotency-Key deduplication and lock store."""

    def __init__(
        self,
        db_path: str = ":memory:",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._db_path = db_path
        self._clock = clock
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            db_path,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(SCHEMA_SQL)

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> IdempotencyRecord:
        response: CachedResponse | None = None
        if row["status"] == STATUS_COMPLETED:
            response = CachedResponse(
                status_code=row["response_status"],
                body=row["response_body"],
                headers=json.loads(row["response_headers"]),
            )
        return IdempotencyRecord(
            scope=row["scope"],
            idempotency_key=row["idempotency_key"],
            request_hash=row["request_hash"],
            status=row["status"],
            lock_owner=row["lock_owner"],
            fence_token=row["fence_token"],
            lock_expires_at=row["lock_expires_at"],
            attempts=row["attempts"],
            response=response,
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            expires_at=row["expires_at"],
        )

    def get_record(
        self, scope: str, idempotency_key: str 
    ) -> IdempotencyRecord | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT *
                FROM idempotency_keys
                WHERE scope = ? AND idempotency_key = ?
                """,
                (scope, idempotency_key),
            ).fetchone()
            return self._row_to_record(row) if row is not None else None

    def begin(
        self,
        scope: str,
        idempotency_key: str,
        request_hash: str,
        owner: str,
        *,
        ttl_seconds: float = 86400.0,
        lock_ttl_seconds: float = 30.0,
    ) -> AcquireResult:
        """Atomically claim a key, replay a cached response, or report in-flight."""
        if not scope.strip():
            raise ValueError("scope must not be empty")
        if not idempotency_key.strip():
            raise ValueError("idempotency_key must not be empty")
        if not request_hash.strip():
            raise ValueError("request_hash must not be empty")
        if not owner.strip():
            raise ValueError("owner must not be empty")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")
        if lock_ttl_seconds <= 0:
            raise ValueError("lock_ttl_seconds must be > 0")

        now = float(self._clock())
        lock_expires_at = now + lock_ttl_seconds
        expires_at = now + ttl_seconds

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT *
                    FROM idempotency_keys
                    WHERE scope = ? AND idempotency_key = ?
                    """,
                    (scope, idempotency_key),
                ).fetchone()

                if row is None:
                    self._conn.execute(
                        """
                        INSERT INTO idempotency_keys (
                            scope, idempotency_key, request_hash, status,
                            lock_owner, fence_token, lock_expires_at, attempts,
                            response_status, response_body, response_headers,
                            created_at, updated_at, expires_at
                        )
                        VALUES (?, ?, ?, ?, ?, 1, ?, 1, NULL, NULL, NULL, ?, ?, ?)
                        """,
                        (
                            scope,
                            idempotency_key,
                            request_hash,
                            STATUS_IN_PROGRESS,
                            owner,
                            lock_expires_at,
                            now,
                            now,
                            expires_at,
                        ),
                    )
                    self._conn.execute("COMMIT")
                    return AcquireResult(
                        outcome=OUTCOME_ACQUIRED,
                        scope=scope,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                        fence_token=1,
                        recovered=False,
                        attempts=1,
                    )
                
                key_expired = row["expires_at"] <= now and (
                    row["status"] == STATUS_COMPLETED 
                    or row["lock_expires_at"] <= now
                )
                if key_expired:
                    new_token = row["fence_token"] + 1
                    self._conn.execute(
                        """
                        UPDATE idempotency_keys
                        SET request_hash = ?,
                            status = ?,
                            lock_owner = ?,
                            fence_token = ?,
                            lock_expires_at = ?,
                            attempts = 1,
                            response_status = NULL,
                            response_body = NULL,
                            responser_headers = NULL,
                            created-at = ?,
                            updated_at = ?
                            expires_at = ?,
                        WHERE scope = ? AND idempotency_key = ?
                        """,
                        (
                            request_hash,
                            STATUS_IN_PROGRESS,
                            owner,
                            new_token,
                            lock_expires_at,
                            now,
                            now,
                            expires_at,
                            scope,
                            idempotency_key,
                        ),
                    )
                    self._conn.execute("COMMIT")
                    return AcquireResult(
                        outcome=OUTCOME_ACQUIRED,
                        scope=scope,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                        fence_token=new_token,
                        recovered=False,
                        attempts=1,
                    )

                if row["request_hash"] != request_hash:
                    raise IdempotencyMismatchError(
                        f"Key {idempotency_key!r} reused with a different request payload"
                    )

                if row["status"] == STATUS_COMPLETED:
                    cached = CachedResponse(
                        status_code=row["response_status"],
                        body=row["response_body"],
                        headers=json.loads(row["response_headers"]),
                    )
                    self._conn.execute("COMMIT")
                    return AcquireResult(
                        outcome=OUTCOME_REPLAY,
                        scope=scope,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                        fence_token=None,
                        recovered=False,
                        attempts=row["attempts"],
                        response=cached,
                    )

                if row["lock_expires_at"] > now:
                    retry_after = max(0.0, row["lock_expires_at"] - now)
                    self._conn.execute("COMMIT")
                    return AcquireResult(
                        outcome=OUTCOME_IN_PROGRESS,
                        scope=scope,
                        idempotency_key=idempotency_key,
                        request_hash=request_hash,
                        fence_token=None,
                        recovered=False,
                        attempts=row["attempts"],
                        retry_after=retry_after,
                    )

                new_token = row["fence_token"] + 1
                new_attempts = row["attempts"] + 1
                cur = self._conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET lock_owner = ?,
                        fence_token = ?,
                        lock_expires_at = ?,
                        attempts = ?,
                        updated_at = ?,
                        expires_at = ?
                    WHERE scope = ?
                      AND idempotency_key = ?
                      AND status = ?
                      AND fence_token = ?
                    """,
                    (
                        owner,
                        new_token,
                        lock_expires_at,
                        new_attempts,
                        now,
                        expires_at,
                        scope,
                        idempotency_key,
                        STATUS_IN_PROGRESS,
                        row["fence_token"],
                    ),
                )
                if cur.rowcount != 1:
                    raise IdempotencyError("Concurrent modification while recovering stale lock")
                self._conn.execute("COMMIT")
                return AcquireResult(
                    outcome=OUTCOME_ACQUIRED,
                    scope=scope,
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                    fence_token=new_token,
                    recovered=True,
                    attempts=new_attempts,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def complete(
        self,
        scope: str,
        idempotency_key: str,
        fence_token: int,
        status_code: int,
        body: str,
        headers: dict[str, str] | None = None,
        ttl_seconds: float | None = None,
    ) -> IdempotencyRecord:
        if not isinstance(fence_token, int) or isinstance(fence_token, bool) or fence_token < 1:
            raise ValueError("fence_token must be a positive integer")
        if not isinstance(status_code, int) or isinstance(status_code, bool) or not (100 <= status_code <= 599):
            raise ValueError("status_code must be an HTTP status code between 100 and 599")
        if ttl_seconds is not None and ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")

        now = float(self._clock())
        headers_json = json.dumps(dict(headers) if headers else {}, sort_keys=True)

        self._conn.execute("BEGIN IMMEDIATE")
        try: 
            row = self._conn.execute(
                "SELECT * FROM idempotency_keys WHERE scope = ? AND idempotency_key = ?",
                (scope, idempotency_key),
            ).fetchone()

            if row is None:
                raise StaleLockError(
                    f"No active idempotency lock for ({scope!r}, {idempotency_key!r})"
                )
            if row["status"] != STATUS_IN_PROGRESS:
                raise StaleLockError(
                    f"Cannot complete key in status {row['status']!r}"
                )
            if row["fence_token"] != fence_token:
                raise StaleLockError(
                    f"Stale fence token: expected {row['fence_token']}, got {fence_token}"
                )

            expires_at = (now + ttl_seconds) if ttl_seconds is not None else row["expires_at"]
            cur = self._conn.execute(
                """
                UPDATE idempotency_keys
                SET status = ?,
                    lock_owner = NULL,
                    lock_expires_at = NULL,
                    response_status = ?,
                    response_body = ?,
                    response_headers = ?,
                    updated_at = ?,
                    expires_at = ?
                WHERE scope = ?
                  AND idempotency_key = ?
                  AND status = ?
                  AND fence_token = ?
                """,
                (
                    STATUS_COMPLETED,
                    status_code,
                    body,
                    headers_json,
                    now,
                    expires_at,
                    scope,
                    idempotency_key,
                    STATUS_IN_PROGRESS,
                    fence_token,
                ),
            )
            if cur.rowcount != 1:
                raise StaleLockError(
                    "Concurrent modification while completing idempotency key"
                )

            updated = self._conn.execute(
                "SELECT * FROM idempotency_keys WHERE scope = ? AND idempotency_key = ?",
                (scope, idempotency_key),
            ).fetchone()
            self._conn.execute("COMMIT")
            return self._row_to_record(updated)
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def abort(
        self,
        scope: str,
        idempotency_key: str,
        fence_token: int,
    ) -> bool:
        if not isinstance(fence_token, int) or isinstance(fence_token, bool) or fence_token < 1:
            raise ValueError("fence_token must be a positivr integer")

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                DELETE FROM idempotency_keys
                WHERE scope = ?
                  AND idempotency_key = ?
                  AND status = ?
                  AND fence_token = ?
                """,
                (scope, idempotency_key, STATUS_IN_PROGRESS, fence_token),
            )
            deleted = cur.rowcount == 1
            self._conn.execute("COMMIT")
            return deleted 
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise 

    def purge_expired(self, before: float | None = None) -> int:
        cutoff = float(self._clock()) if before is None else float(before)

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                "DELETE FROM idempotency_keys WHERE expires_at <= ?",
                (cutoff,),
            )
            deleted = max(cur.rowcount, 0)
            self._conn.execute("COMMIT")
            return deleted 
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise 

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> IdempotencyKeyStore:
        return self 

    def __exit__(self, *_: object) -> None:
        self.close()

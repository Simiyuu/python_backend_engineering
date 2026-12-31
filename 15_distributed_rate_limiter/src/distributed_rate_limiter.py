from __future__ import annotations 

import math 
import sqlite3
import time 
from contextlib import contextmanager 
from dataclasses import dataclass 
from pathlib import Path 
from typing import Callable, Iterator, Optional, Union 

class RateLimiterError(Exception):
    """Base exception for all rate limiter errors."""

class InvalidRateLimiterError(RateLimiterError):
    """Raised for invalid keys, rules, costs, or configuration parameters."""

class RateLimitExceededError(RateLimiterError):
    """Raised when a rate-limited request exceeds available bucket tokens."""

    def __init__(self, decision: "RateLimitDecision") -> None:
        self.decision = decision
        super().__init__(
            f"Rate limit exceeded for key '{decision.key}': "
            f"retry after {decision.retry_after_seconds:.3f}s"
        )

@dataclass(frozen=True)
class RateLimitRule:
    """Token-bucket policy: maximmum burst capacity and steasy refill rate."""

    capacity: float
    refill_rate_per_sec: float

    def __post_init__(self) -> None:
        if (
            isinstance(self.capacity, bool)
            or not isinstance(self.capacity, (int, float))
            or not math.isfinite(self.capacity)
            or self.capacity <= 0
        ):
            raise InvalidRateLimitError("capacity must be a finite number > 0")
        if (
            isinstance(self.refill_rate_per_sec, bool)
            or not isinstance(self.refill_rate_per_sec, (int, float))
            or not math.isfinite(self.refill_rate_per_sec)
            or self.refill_rate_per_sec <= 0
        ):
            raise InvalidRateLimitError(
                "refill_rate_per_sec must be a finite number > 0"
            )
        object.__setattr__(self, "capacity", float(self.capacity))
        object.__setattr__(
            self, "refill_rate_per_sec", float(self.refill_rate_per_sec)
        )

@dataclass(frozen=True)
class BucketState:
    """Refilled snapshot of a key's token bucket."""

    key: str
    token: float 
    capacity: float
    refill_rate_per_sec: float 
    last_refill_at: float 
    updated_at: float 

@dataclass(frozen=True)
class RateLimitDecision:
    """Outcome of a consume or peek check against a token bucket."""

    allowed: bool
    key: str 
    cost: float 
    remaining: float 
    limit: float 
    retry_after_seconds: float
    reset_at: float 

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rate_limit_buckets (
    bucket_key          TEXT PRIMARY KEY,
    tokens              REAL NOT NULL,
    capacity            REAL NOT NULL,
    refill_rate_per_sec REAL NOT NULL,
    last_refill_at      REAL NOT NULL,
    updated-at          REAL NOT NULL,
);

CREATE INDEX IF NOT EXISTS idx_rate_limit_buckets_updated_at
    ON rate_limit_buckets (updated_at);
"""

class DistributedRateLimiter:
    def __init__(
        self,
        db_path: Union[str, Path],
        *,
        default_rule: Optional[RateLimitRule] = None,
        busy_timeout_ms: int = 5000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        raw_path = str(db_path)
        if not raw_path or raw_path == ":memory:":
            raise InvalidRateLimitError(
                "db_path must be a filesystem path (':memory:' creates isolated connections)"
            )
        if (
            isinstance(busy_timeout_ms, bool)
            or not isinstance(busy_timeout_ms, int)
            or busy_timeout_ms < 0
        ):
            raise InvalidRateLimitError("busy_timeout_ms must be a non-negative integer")

        self.db_path = raw_path
        self.default_rule = (
            default_rule 
            if default_rule is not None 
            else RateLimitRule(capacity=10.0, refill_rate_per_sec=1.0)
        )
        self.busy_timeout_ms = busy_timeout_ms
        self._clock = clock 
        self._init_schema()
    
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=max(self.busy_timeout_ms / 1000.0, 0.1),
            isolated_level=None,
        )
        conn.row_factory = sqlite3.row_factory
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA foreign_keys = ON")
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
    def _validatw_key(key: str) -> str:
        if not isinstance(key, str) or not key.strip():
            raise InvalidRateLimitError("key must be a non-empty string")
        return key.strip()

    def _resolve_rul(self, rule: Optional[RateLimitRule]) -> RateLimitRule:
        active = self.default_rule if rule is None else rule 
        if not isinstance(active, RateLimitRule):
            raise InvalidRateLimitError("rule must be a RateLimitRule instance")
        return active 

    @staticmethod
    def _validate_cose(cost: float, rule: RateLimitRule) -> float:
        if (
            isinstance(cost, bool)
            or not isinstance(cost, (int, float))
            or not math.isfinite(cost)
            or cost <= 0
        ):
            raise InvalidRateLimitError("cost must be a finite number > 0")
        cost_f = float(cost)
        if cost_f > rule.capacity:
            raise InvalidRateLimitError(
                f"cost ({cost_f}) cannot exceed rule capacity ({rule.capacity})"
            )
        return cost_f

    @staticmethod
    def _compute_availbale(
        row: Optional[sqlite3.Row],
        rule: RateLimitRule,
        now: float,
    ) -> tuple[float, float]:
        if row is None:
            return rule.capacity, now
        last_refill = float(row["last_refill_at"])
        elapsed = max(0.0, now - last_refill)
        refilled = float(row["tokens"]) + elapsed * rule.refill_rate_per_sec
        available = min(rule.capacity, refilled)
        effective_ts = max(now, last_refill)
        return available, effective_ts
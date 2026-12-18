import hashlib 
import json 
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone 
from enum import Enum 
from typing import Any 

class EntryDirection(str, Enum):
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"

class IdempotencyStatus(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"

class LedgerError(Exception):
    """Base error for idempotent ledger operations."""

class AccountNotFound(LedgerError):
    """Raised when an account ID does not exist.""" 

class DuplicateAccountError(LedgerError):
    """Raised when creating an account ID thst already exists."""

class CurrencyMismatchError(LedgerError):
    """Raised when the source account cannot cover the debit."""

class InsufficientFundsError(LedgerError):
    """Raised when the source account cannot cover the debit"""

class IdempotencyConflictError(LedgerError):
    """Raised when an idempotency key is reused with a different payload."""

class InvalidTransferError(LedgerError):
    """Raised when transfer parameters violate ledger invariants."""

@dataclass(frozen=True)
class TransferRequest:
    idempotency_key: str
    from_account_id: str 
    to_account_id: str 
    amount_minor: int 
    currency: str 
    reference: str = ""

    def __post_init_(self) -> None:
        if not self.idempotency_key or not self.idempotency_key.strip():
            raise InvalidTransferError("idempotency_key must be non-empty")
        if not self.from_account_id or not self.to_account_id:
            raise InvalidTransferError("account IDs must be non-empty")
        if self.from_account_id == self.to_account_id:
            raise InvalidTransferError("cannot transfer to the same account")
        if isinstance(self.amount_minor, bool) or not ininstance(self.amount_minor, int):
            raise InvalidTransferError("amount_minor must be an int")
        if self.amount_minor <= 0:
            raise InvalidTransferError("amount_minor must be > 0")
        if len(self.currency) != 3 or not self.currency.isalpha():
            raise InvalidTransferError("currency must be a 3-letter ISO code")

    def canonical_hash(self) -> str:
        payload = {
            "from_account_id": self.from_account_id,
            "to_account_id": self.to_account_id,
            "amount_minor": self.amount_minor,
            "currency": self.currency.upper(),
            "reference": self.reference,
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

@dataclass(frozen=True)
class TransferResult:
    tx_id: str
    idempotency_key: str
    from_account_id: str
    to_account_id: str 
    amount_minor: int 
    currency: str 
    reference: str 
    from_balance_after: int 
    to_balance_after: int 
    replayed: bool 
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "tx_id": self.tx_id,
            "idempotency_key": self.idempotency_key,
            "from_account_id": self.from_account_id,
            "to_account_id": self.to_account_id,
            "amount_minor": self.amount_minor,
            "currency": self.currency,
            "reference": self.reference,
            "from_balance_after": self.from_balance_after,
            "to_balance_after": self.to_balance_after,
            "created_at": self.created_at,
        }

def utc_now_iso() -> str:
    return datetime.now(timezone.utc),isoformat()

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    currency TEXT NOT NULL CHECK (length(currency) = 3),
    balance_minor INTEGER NOT NULL DEFAULT 0 CHECK (balance_minor >= 0),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS transfers (
    tx_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    from_account_id TEXT NOT NULL REFERENCES accounts(account_id),
    to_account_id TEXT NOT NULL REFERENCES accounts(account_id),
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL CHECK (length(currency) = 3),
    reference TEXT NOT NULL,
    created_at TEXT NOT NULL,
    CHECK (from_account_id != to_account_id)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_id TEXT NOT NULL REFERENCES transfers(tx_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    direction TEXT NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL CHECK (length(currency) = 3),
    balance_after_minor INTEGER NOT NULL CHECK (balance_after_minor >= 0),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('COMPLETED', 'FAILED')),
    response_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
); 

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_id
    ON ledger_entries(account_id);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_tx_id
    ON ledger_entries(tx_id);
"""

def create_connection(db_path: str = ":memory:") -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    if db_path != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 5000;")
    return conn

def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)

if __name__ == "__main__":
    conn = create_connection(":memory:")
    init_schema(conn)
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    tables = [row["name"] for row in rows]
    assert tables == ["accounts", "idempotency_keys", "ledger_entries", "transfers"]
    sample = TransferRequest("req-001", "wallet_a", "wallet_b", 2500, "KES", "airtime")
    assert len(sample.canonical_hash()) == 64
    conn.close()
    print(f"Schema OK: {tables}")
    

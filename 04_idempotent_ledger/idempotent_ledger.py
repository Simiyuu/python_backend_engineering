import hashlib 
import json 
import sqlite3
import uuid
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

class AccountNotFoundError(LedgerError):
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

    def __post_init__(self) -> None:
        if not self.idempotency_key or not self.idempotency_key.strip():
            raise InvalidTransferError("idempotency_key must be non-empty")
        if not self.from_account_id or not self.to_account_id:
            raise InvalidTransferError("account IDs must be non-empty")
        if self.from_account_id == self.to_account_id:
            raise InvalidTransferError("from_account__id and to_account_id must differ.")
        if isinstance(self.amount_minor, bool) or not isinstance(self.amount_minor, int):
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
    return datetime.now(timezone.utc).isoformat()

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

ERROR_CLASS_MAP: dict[str, type[LedgerError]] = {
    "AccountNotFoundError": AccountNotFoundError,
    "CurrencyMismatchError": CurrencyMismatchError,
    "InsufficientFundsError": InsufficientFundsError,
}

class IdempotentLedger:
    def __init__(self, db_path: str = ":memory:") -> None:
        self.conn = create_connection(db_path)
        init_schema(self.conn)

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "IdempotentLedger":
        return self
    
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _record_failure(
        self,
        idempotency_key: str,
        request_hash: str,
        exc: LedgerError,
    ) -> None:
        now = utc_now_iso()
        payload = {
            "error_type": type(exc).__name__,
            "message": str(exc),
        }
        self.conn.execute(
            """
            INSERT INTO idempotency_keys (
                idempotency_key, request_hash, status, response_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                idempotency_key,
                request_hash,
                IdempotencyStatus.FAILED.value,
                json.dumps(payload),
                now, 
                now,
            ),
        )

    def _replay_existing(
        self,
        row: sqlite3.Row,
        idempotency_key: str,
        request_hash: str,
    ) -> TransferResult:
        if row["request_hash"] != request_hash:
            raise IdempotencyConflictError(
                f"Idempotency_key 'idempotency_key' already used with a different payload"
            )
        payload = json.loads(row["response_json"])
        if row["status"] == IdempotencyStatus.COMPLETED.value:
            return TransferResult(**payload, replayed=True)
        err_cls = ERROR_CLASS_MAP.get(payload.get("error_type", ""), LedgerError)
        raise err_cls(f"[REPLAYED] {payload.get('message', 'previous transfer failed')}")

    def create_account(
        self,
        account_id: str,
        currency: str,
        initial_balance_minor: int = 0,
    ) -> dict[str, Any]:
        if not account_id or not account_id.strip():
            raise InvalidTransferError("account_id must be non-empty")
        if len(currency) != 3 or not currency.isalpha():
            raise InvalidTransferError("currency must be a 3-letter ISO code")
        if isinstance(initial_balance_minor, bool) or not isinstance(initial_balance_minor, int):
            raise InvalidTransferError("initial_balance_minor must be an int")
        if initial_balance_minor < 0:
            raise InvalidTransferError("initial_balance_minor must be >= 0")

        norm_currency = currency.upper()
        now = utc_now_iso()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                """
                INSERT INTO accounts (account_id, currency, balance_minor, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (account_id, norm_currency, initial_balance_minor, now),
            )
            self.conn.execute("COMMIT")
        except sqlite3.IntegrityError as exc:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise DuplicateAccountError(f"account '{account_id}' already exists") from exc
        except Exception:
            if self.conn.in_transcation:
                self.conn.execute("ROLLBACK")
            raise

        return {
            "account_id": account_id,
            "currency": norm_currency,
            "balance_minor": initial_balance_minor,
            "created_at": now,
        }

    def get_account(self, account_id: str) -> dict[str, Any]:
        row = self.conn.execute(
            "SELECT account_id, currency, balance_minor, created_at FROM accounts WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        if row is None:
            raise AccountNotFoundError(f"account '{account_id}' not found")
        return dict(row)

    def get_balance(self, account_id: str) -> int:
        return int(self.get_account(account_id)["balance_minor"])

    def get_entries(self, account_id: str) -> list[duct[str, Any]]:
        self.get_account(account_id)
        rows = self.conn.execute(
            """
            SELECT entry_id, tx_id, account_id, direction, amount_minor,
                currency, balance_after_minor, created_at
            FROM ledger_entries
            WHERE account_id = ?
            ORDER BY entry_id ASC
            """,
            (account_id,),
        ).fetchall()
        return [dict(row) for row in rows]

    def transfer(self, request: TransferRequest) -> TransferResult:
        norm_currency = request.currency.upper()
        request_hash = request.canonical_hash()

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self.conn.execute(
                """
                SELECT request_hash, status, response_json
                FROM idempotency_keys
                WHERE idempotency_key = ?
                """,
                (request.idempotency_key,),
            ).fetchone()
            if existing is not None:
                self.conn.execute("COMMIT")
                return self._replay_existing(existing, request.idempotency_key, request_hash)

            from_row = self.conn.execute(
                "SELECT account_id, currency, balance_minor FROM accounts WHERE account_id = ?",
                (request.from_account_id,),
            ).fetchone()
            if from_row is None:
                err = AccountNotFoundError(f"source account '{request.from_account_id}' not found")
                self._record_failure(request.idempotency_key, request_hash, err)
                self.conn.execute("COMMIT")
                raise err

            to_row = self.conn.execute(
                "SELECT account_id, currency, balance_minor FROM accounts WHERE account_id = ?",
                (request.to_account_id,),
            ).fetchone()
            if to_row is None:
                err = AccountNotFoundError(f"destination account '{request.to_account_id}' not found")
                self._record_failure(request.idempotency_key, request_hash, err)
                self.conn.execute("COMMIT")
                raise err

            if from_row["currency"] != norm_currency or to_row["currency"] != norm_currency:
                err = CurrencyMismatchError(
                    f"currency mismatch: from={from_row['currency']}, "
                    f"to={to_row['currency']}, req={norm_currency}"
                )
                self._record_failure(request.idempotency_key, request_hash, err)
                self.conn.execute("COMMIT")
                raise err

            if from_row["balance_minor"] < request.amount_minor:
                err = InsufficientFundsError(
                    f"account '{request.from_account_id}' has {from_row['balance_minor']}, "
                    f"needs {request.amount_minor}"
                )
                self._record_failure(request.idempotency_key, request_hash, err)
                self.conn.execute("COMMIT")
                raise err

            from_after = from_row["balance_minor"] - request.amount_minor
            to_after = to_row["balance_minor"] + request.amount_minor
            tx_id = f"tx_{uuid.uuid4().hex}"
            now = utc_now_iso()

            self.conn.execute(
                "UPDATE accounts SET balance_minor = ? WHERE account_id = ?",
                (from_after, request.from_account_id),
            )
            self.conn.execute(
                "UPDATE accounts SET balance_minor = ? WHERE account_id = ?",
                (to_after, request.to_account_id),
            )
            self.conn.execute(
                """
                INSERT INTO transfers (
                    tx_id, idempotency_key, from_account_id, to_account_id,
                    amount_minor, currency, reference, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tx_id,
                    request.idempotency_key,
                    request.from_account_id,
                    request.to_account_id,
                    request.amount_minor,
                    norm_currency,
                    request.reference,
                    now,
                ),
            )
            self.conn.executemany(
                """
                INSERT INTO ledger_entries (
                    tx_id, account_id, direction, amount_minor,
                    currency, balance_after_minor, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        tx_id,
                        request.from_account_id,
                        EntryDirection.DEBIT.value,
                        request.amount_minor,
                        norm_currency,
                        from_after,
                        now,
                    ),
                    (
                        tx_id,
                        request.to_account_id,
                        EntryDirection.CREDIT.value,
                        request.amount_minor,
                        norm_currency,
                        to_after,
                        now,
                    ),
                ],
            )

            result = TransferResult(
                tx_id=tx_id,
                idempotency_key=request.idempotency_key,
                from_account_id=request.from_account_id,
                to_account_id=request.to_account_id,
                amount_minor=request.to_account_id,
                currency=norm_currency,
                reference=request.reference,
                from_balance_after=from_after,
                to_balance_after=to_after,
                replayed=False,
                created_at=now,
            )
            self.conn.execute(
                """
                INSERT INTO idempotency_keys (
                    idempotency_key, request_hash, status, response_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    request.idempotency_key,
                    request_hash,
                    IdempotencyStatus.COMPLETED.value,
                    json.dumps(result.to_dict()),
                    now, 
                    now,
                ),
            )
            self.conn.execute("COMMIT")
            return result 
        except LedgerError:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise 
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def verify_invariants(self) -> dict[str, Any]:
        totals = self.conn.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount_minor ELSE 0 END), 0) AS debits,
                COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_minor ELSE 0 END), 0) AS credits
            FROM ledger_entries
            """
        ).fetchone()
        debits = int(totals["debits"])
        credits = int(totals["credits"])

        unbalanced_txs = self.conn.execute(
            """
            SELECT tx_id
            FROM ledger_entries
            GROUP BY tx_id
            HAVING COUNT(*) != 2
                OR SUM(CASE WHEN direction = 'DEBIT' THEN amount_minor ELSE -amount_minor END) != 0
            """
        ).fetchall()

        stale_accounts = self.conn.execute(
            """
            SELECT a.account_id
            FROM accounts a
            JOIN ledger_entries le ON le.account_id = a.account_id
            WHERE le.entry_id = (
                SELECT MAX(entry_id) FROM ledger_entries WHERE account_id = a.account_id
            )
            AND a.balance_minor != le.balance_after_minor
            """
        ).fetchall()

        ok = debits == credits and not unbalanced_txs and not stale_accounts
        return {
            "ok": ok,
            "total_debits": debits,
            "total_credits": credits,
            "unbalanced_tx_count": len(unbalanced_txs),
            "stale_account_count": len(stale_accounts),
        }

if __name__ == "__main__":
    import tempfile
    from pathlib import Path

    def expect_error(exc_type, fn, contains=None):
        try:
            fn()
        except exc_type as exc:
            if contains is not None:
                assert contains in str(exc), f"Expected {contains!r} in {exc!r}"
            return exc
        raise AssertionError(f"Expected {exc_type.__name__} to be raised")

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = str(Path(tmpdir) / "ledger_test.db")
        ledger = IdempotentLedger(db_path)
        try:
            # 1. Setup accounts (integr minor units, e.g. cents)
            ledger.create_account("alice", "KES", initial_balance_minor=100_000)
            ledger.create_account("bob", "KES", initial_balance_minor=20_000)
            ledger.create_account("carol", "USD", initial_balance_minor=50_000)
            before_alice = len(ledger.get_entries("alice"))
            before_bob = len(ledger.get_entries("bob"))
            print("[1] Accounts created: alice=100000 KES, bob=20000 KES, carol=50000 USD")

            # 2. First transfer (atomic double-entry write)
            req = TransferRequest(
                idempotency_key="pay-001",
                from_account_id="alice",
                to_account_id="bob",
                amount_minor=25_000,
                currency="KES",
                reference="INV-1001",
            )
            first = ledger.transfer(req)
            assert first.replayed is False
            assert first.from_balance_after == 75_000
            assert first.to_balance_after == 45_000
            assert ledger.get_balance("alice") == 75_000
            assert ledger.get_balance("bob") == 45_000 
            assert len(ledger.get_entries("alice")) == before_alice + 1
            assert len(ledger.get_entries("bob")) == before_bob + 1
            ledger.verify_invariants()
            print(f"[2] Transfer OK:        tx={first.tx_id} | replayed={first.replayed} | alice=75000 bob=45000")

            # 3. Exact idempotent replay (same key, identical payload)
            second = ledger.transfer(req)
            assert first.tx_id == second.tx_id
            assert second.replayed is True
            assert second.from_balance_after == 75_000
            assert second.to_balance_after == 45_000
            assert len(ledger.get_entries("alice")) == before_alice + 1
            assert len(ledger.get_entries("bob")) == before_bob + 1
            ledger.verify_invariants()
            print(f"[3] Replay OK:          tx_id{second.tx_id} | replayed={second.replayed} | no double-debit")

            # 4. Idempotency key conflict (same key, mutated payload)
            conflict_req = TransferRequest(
                idempotency_key="pay-001",
                from_account_id="alice",
                to_account_id="bob",
                amount_minor=30_000,
                currency="KES",
                reference="INV-1001",
            )
            conflict_exc = expect_error(
                IdempotencyConflictError,
                lambda: ledger.transfer(conflict_req),
            )
            assert ledger.get_balance("alice") == 75_000
            assert ledger.get_balance("bob") == 45_000
            print(f"[4] Conflict OK:      raised {type(conflict_exc).__name__}")

            # 5. Terminal FAILED caching + replay (InsufficientFundsError)
            insuff_req = TransferRequest(
                idempotency_key="pay-fail-001",
                from_account_id="alice",
                to_account_id="bob",
                amount_minor=999_000,
                currency="KES",
                reference="INV-FAIL",
            )
            first_fail = expect_error(
                InsufficientFundsError,
                lambda: ledger.transfer(insuff_req),
            )
            replayed_fail = expect_error(
                InsufficientFundsError,
                lambda: ledger.transfer(insuff_req),
                contains="[REPLAYED]",
            )
            assert ledger.get_balance("alice") == 75_000
            assert ledger.get_balance("bob") == 45_000
            assert len(ledger.get_entries("alice")) == before_alice + 1
            assert len(ledger.get_entries("bob")) == before_bob + 1
            ledger.verify_invariants()
            print(f"[5] Failed replay OK: {first_fail} -> {replayed_fail}")

            # 6. Domain guardrails (currency mismatch, missing account, invalid transfer)
            mismatch_req = TransferRequest(
                idempotency_key="pay-bad-ccy",
                from_account_id="alice",
                to_account_id="carol",
                amount_minor=1_000,
                currency="KES",
                reference="BAD-CCY",
            )
            expect_error(CurrencyMismatchError, lambda: ledger.transfer(mismatch_req))

            missing_req = TransferRequest(
                idempotency_key="pay-missing",
                from_account_id="alice",
                to_account_id="ghost",
                amount_minor=1_000,
                currency="KES",
                reference="MISSING-ACCT",
            )
            expect_error(AccountNotFoundError, lambda: ledger.transfer(missing_req))

            expect_error(
                InvalidTransferError,
                lambda: ledger.transfer(
                    TransferRequest(
                        idempotency_key="pay-self",
                        from_account_id="alice",
                        to_account_id="alice",
                        amount_minor=1_000,
                        currency="KES",
                        reference="SELF-TRANSFER",
                    )
                ),
            )
            ledger.verify_invariants()
            print("[6] Guardrails OK:         CurrencyMismatch, AccountNotFound, InvalidTransfer")
        finally:
            ledger.close()

        # 7. Crash recovery / WAL-mode persistence across restart
        recovered = IdempotentLedger(db_path)
        try:
            assert recovered.get_balance("alice") == 75_000
            assert recovered.get_balance("bob") == 45_000
            post_restart = recovered.transfer(req)
            assert post_restart.tx_id == first.tx_id 
            assert post_restart.replayed is True
            expect_error(
                InsufficientFundsError,
                lambda: recovered.transfer(insuff_req),
                contains="[REPLAYED]",
            )
            recovered.verify_invariants()
            print(f"[7] Recovery OK:           persisted across restart (tx={post_restart.tx_id})")
        finally:
            recovered.close()

    print("04_idempotent_ledger FULL SUITE OK")



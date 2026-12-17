from __future__ import annotations 

from dataclasses import dataclass 
from enum import Enum 
import json 
import sqlite3 
import time 
from typing import Any, Callable 

class SagaStatus(str, Enum):
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    COMPENSATED = "COMPENSATED"
    COMPENSATING = "COMPENSATING"
    FAILED_COMPENSATION = "FAILED_COMPENSATION"

class SagaError(Exception):
    """Base exception for saga orchestration errors."""

class StepExecutionError(SagaError):  
    """Raised when a forward step exhausts its retry budget."""

class CompensationError(SagaError):
    """Raised when a compensating transaction fails permanently."""

@dataclass(frozen=True)
class SagaStep:
    name: str 
    action: Callable[[dict[str, Any]], dict[str, Any] | None]
    compensate: Callable[[dict[str, Any]], None] | None = None
    max_retries: int = 1

@dataclass
class SagaExecutionResult:
    saga_id: str
    idempotency_key: str
    status: SagaStatus 
    context: dict[str, Any]
    executed_steps: list[str]
    compensated_steps: list[str]
    error_message: str | None = None 

class SagaOrchestrator:
    def __init__(self, db_path: str = ":memory:") -> None:
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row 
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sagas (
                    saga_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    status TEXT NOT NULL,
                    context_json TEXT NOT NULL,
                    error_message TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                    )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS saga_step_logs (
                saga_id TEXT NOT NULL,
                step_index INTEGER NOT NULL,
                step_name TEXT NOT NULL,
                phase TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                output_json TEXT,
                error_message TEXT,
                recorded_at REAL NOT NULL,
                PRIMARY KEY (saga_id, step_index, phase)
                )
                """
            )

    def execute(
        self,
        saga_id: str,
        idempotency_key: str,
        steps: list[SagaStep],
        initial_payload: dict[str, Any] | None = None,
    ) -> SagaExecutionResult:
        if not steps:
            raise SagaError("Saga requires at least one step.")

        existing = self.conn.execute(
            """
            SELECT saga_id, idempotency_key, status, context_json, error_message
            FROM sagas
            WHERE idempotency_key = ?
            """,
            (idempotency_key,),
        ).fetchone()

        if existing is not None:
            saga_id = str(existing["saga_id"])
            current_status = SagaStatus(str(existing["status"]))
            context: dict[str, Any] = json.loads(str(existing["context_json"]))
            if current_status in {
                SagaStatus.COMPLETED,
                SagaStatus.COMPENSATED,
                SagaStatus.FAILED_COMPENSATION,
            }:
                return self._build_result(saga_id)
        else:
            now = time.time()
            current_status = SagaStatus.RUNNING
            context = dict(initial_payload or {})
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO sagas (
                        saga_id, idempotency_key, status, context_json,
                        error_message, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, NULL, ?, ?)
                    """,
                    (
                        saga_id,
                        idempotency_key,
                        current_status.value,
                        json.dumps(context),
                        now, 
                        now,
                    ),
                )

        if current_status == SagaStatus.RUNNING:
            failed = False 
            for idx, step in enumerate(steps):
                if self._has_step_status(saga_id, idx, "FORWARD", "SUCCEEDED"):
                    continue

                attempts_allowed = max(1, step.max_retries)
                last_error = ""
                succeeded = False 

                for attempt in range(1, attempts_allowed + 1):
                    try:
                        output = step.action(dict(context))
                        if output:
                            context.update(output)
                        self._record_step(
                            saga_id=saga_id,
                            step_index=idx,
                            step_name=step.name,
                            phase="FORWARD",
                            status="SUCCEEDED",
                            attempts=attempt,
                            output=output,
                            error_message=None,
                        )
                        self._update_saga_context(saga_id, context)
                        succeeded = True
                        break
                    except Exception as exc:
                        last_error = str(exc)

                if not succeeded:
                    failure_msg = f"Step '{step.name}' failed: {last_error}"
                    self._record_step(
                        saga_id=saga_id,
                        step_index=idx,
                        step_name=step.name,
                        phase="FORWARD",
                        status="FAILED",
                        attempts=attempts_allowed,
                        output=None,
                        error_message=last_error,
                    )
                    self._update_saga_status(
                        saga_id, SagaStatus.COMPENSATING, failure_msg
                    )
                    current_status = SagaStatus.COMPENSATING
                    failed = True
                    break

            if not failed:
                self._update_saga_status(saga_id, SagaStatus.COMPLETED, None)
                return self._build_result(saga_id)

            if current_status == SagaStatus.COMPENSATING:
                succeeded_rows = self.conn.execute(
                    """
                    SELECT step_index
                    FROM saga_step_logs
                    WHERE saga_id = ? AND phase = 'FORWARD' AND status = 'SUCCEEDED'
                    ORDER BY step_index DESC
                    """,
                    (saga_id,),
                ).fetchall()

                for row in succeeded_rows:
                    idx = int(row["step_index"])
                    step = steps[idx]
                    if step.compensate is None:
                        continue
                    if self._has_step_status(saga_id, idx, "COMPENSATE", "COMPENSATED"):
                        continue

                    attempts_allowed = max(1, step.max_retries)
                    comp_error = ""
                    compensated = False

                    for attempt in range(1, attempts_allowed + 1):
                        try:
                            step.compensate(dict(context))
                            self._record_step(
                                saga_id=saga_id,
                                step_index=idx,
                                step_name=step.name,
                                phase="COMPENSATE",
                                status="COMPENSATED",
                                attempts=attempt,
                                output=None,
                                error_message=None,
                            )
                            compensated = True
                            break
                        except Exception as exc:
                            comp_error = str(exc)

                    if not compensated:
                        err_msg = (
                            f"Compensation failed at step '{step.name}': {comp_error}"
                        )
                        self._record_step(
                            saga_id=saga_id,
                            step_index=idx,
                            step_name=step.name,
                            phase="COMPENSATE",
                            status="COMPENSATION_FAILED",
                            attempts=attempts_allowed,
                            output=None,
                            error_message=comp_error,
                        )
                        self._update_saga_status(
                            saga_id, SagaStatus.FAILED_COMPENSATION, err_msg
                        )
                        return self._build_result(saga_id)

                existing_err = self.conn.execute(
                    "SELECT error_message FROM sagas WHERE saga_id = ?",
                    (saga_id,),
                ).fetchone()
                preserved_error = (
                    str(existing_err["error_message"])
                    if existing_err and existing_err["error_message"] is not None
                    else None
                )
                self._update_saga_status(
                    saga_id, SagaStatus.COMPENSATED, preserved_error
                )

            return self._build_result(saga_id)

    def _has_step_status(
        self, saga_id: str, step_index: int, phase: str, status: str 
    ) -> bool:
        row = self.conn.execute(
            """
            SELECT 1
            FROM saga_step_logs
            WHERE saga_id = ? AND step_index = ? AND phase = ? AND status = ?
            """,
            (saga_id, step_index, phase, status),
        ).fetchone()
        return row is not None

    def _record_step(
        self,
        saga_id: str,
        step_index: int,
        step_name: str,
        phase: str,
        status: str,
        attempts: int,
        output: dict[str, Any] | None,
        error_message: str | None,
    ) -> None:
        with self.conn:
            self.conn.execute(
                """
                INSERT OR REPLACE INTO saga_step_logs (
                    saga_id, step_index, step_name, phase, status,
                    attempts, output_json, error_message, recorded_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    saga_id,
                    step_index,
                    step_name,
                    phase,
                    status,
                    attempts,
                    json.dumps(output) if output is not None else None,
                    error_message,
                    time.time()
                ),
            )

    def _update_saga_context(
        self, saga_id: str, context: dict[str, Any]
    ) -> None:
        with self.conn:
            self.conn.execute(
                """
                UPDATE sagas
                SET context_json = ?, updated_at = ?
                WHERE saga_id = ?
                """,
                (json.dumps(context), time.time(), saga_id),
            )

    def _update_saga_status(
        self, saga_id: str, status: SagaStatus, error_message: str | None 
    ) -> None:
        with self.conn:
            self.conn.execute(
                """
                UPDATE sagas
                SET status = ?, error_message = ?, updated_at = ?
                WHERE saga_id = ?
                """,
                (status.value, error_message, time.time(), saga_id),
            )

    def _build_result(self, saga_id: str) -> SagaExecutionResult:
        saga_row = self.conn.execute(
            """
            SELECT saga_id, idempotency_key, status, context_json, error_message
            FROM sagas
            WHERE saga_id = ?
            """,
            (saga_id,),
        ).fetchone()
        if saga_row is None:
            raise SagaError(f"Unknown saga_id: {saga_id}")
        
        executed = [
            str(r["step_name"])
            for r in self.conn.execute(
                """
                SELECT step_name
                FROM saga_step_logs
                WHERE saga_id = ? AND phase = 'FORWARD' AND status = 'SUCCEEDED'
                ORDER BY step_index ASC
                """,
                (saga_id,),
            ).fetchall()
        ]
        compensated = [
            str(r["step_name"])
            for r in self.conn.execute(
                """
                SELECT step_name
                FROM saga_step_logs
                WHERE saga_id = ? AND phase = 'COMPENSATE' AND status = 'COMPENSATED'
                ORDER BY step_index DESC
                """,
                (saga_id,),
            ).fetchall()
        ]
        return SagaExecutionResult(
            saga_id=str(saga_row["saga_id"]),
            idempotency_key=str(saga_row["idempotency_key"]),
            status=SagaStatus(str(saga_row["status"])),
            context=json.loads(str(saga_row["context_json"])),
            executed_steps=executed,
            compensated_steps=compensated,
            error_message=(
                str(saga_row["error_message"])
                if saga_row["error_message"] is not None
                else None
            ),
        )

    def get_audit_trail(self, saga_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT step_index, step_name, phase, status, attempts, error_message
            FROM saga_step_logs
            WHERE saga_id = ?
            ORDER BY recorded_at ASC, step_index ASC
            """,
            (saga_id,),
        ).fetchall()
        return [dict(row) for row in rows]

if __name__ == "__main__":
    orchestrator = SagaOrchestrator()
    ledger: dict[str, Any] = {
        "inventory_reserved": False,
        "payment_charged": False,
        "shipment_created": False,
    }

    # 1. Happy path across 3 distrributed steps
    happy_steps = [
        SagaStep(
            name="reserve_inventory",
            action=lambda ctx: (
                ledger.update({"inventory_reserved": True})
                or {"reservation_id": f"RES-{ctx['order_id']}"}
            ),
            compensate=lambda ctx: ledger.update({"payment_charged": False}),
        ),
        SagaStep(
            name="charge_payment",
            action=lambda ctx: (
                ledger.update({"payment_charged": True})
                or {"payment_id": f"PAY-{ctx['order_id']}"}
            ),
            compensate=lambda ctx: ledger.update({"payment_charged": False}),
        ),
        SagaStep(
            name="dispatch_shipment",
            action=lambda ctx: (
                ledger.update({"shipment_created": True})
                or {"shipment_id": f"SHP-{ctx['reservation_id']}"}
            ),
            compensate=lambda ctx: ledger.update({"shipment_created": False}),
        ),
    ]

    res_ok = orchestrator.execute(
        saga_id="saga-001",
        idempotency_key="idem-order-100",
        steps=happy_steps,
        initial_payload={"order_id": "100"},
    )
    assert res_ok.status == SagaStatus.COMPLETED
    assert res_ok.executed_steps == [
        "reserve_inventory",
        "charge_payment",
        "dispatch_shipment",
    ]
    assert res_ok.context["shipment_id"] == "SHP-RES-100"
    assert ledger["shipment_created"] is True

    # 2. Idempotent replay returns cached terminal result without re-running actions
    call_counter = {"count": 0}
    replay_steps = [
        SagaStep(
            name="reserve_inventory",
            action=lambda ctx: call_counter.update(
                {"count": call_counter["count"] + 1}
            ),
        )
    ]
    res_replay = orchestrator.execute(
        saga_id="saga-001-dup",
        idempotency_key="idem-order-100",
        steps=replay_steps,
    )
    assert res_replay.saga_id == "saga-001"
    assert res_replay.status == SagaStatus.COMPLETED
    assert call_counter["count"] == 0

    # 3. Transient retry recovery o step 2
    flaky_attempts = {"n": 0}

    def flaky_charge(ctx: dict[str, Any]) -> dict[str, Any]:
        flaky_attempts["n"] += 1
        if flaky_attempts["n"] < 2:
            raise RuntimeError("Gateway timeout")
        return {"payment_id": "PAY-RETRY-OK"}

    retry_steps = [
        SagaStep(
            name="reserve_inventory",
            action=lambda ctx: {"reservation_id": "RES-200"},
        ),
        SagaStep(
            name="charge_payment",
            action=flaky_charge,
            max_retries=2,
        ),
    ]
    res_retry =orchestrator.execute(
        saga_id="saga-002",
        idempotency_key="idem-order-200",
        steps=retry_steps,
    )
    assert res_retry.status == SagaStatus.COMPLETED
    assert res_retry.context["payment_id"] == "PAY-RETRY-OK"

    # 4. Step 3 failure triggers strict reverse-order compensation (Step 2 -> Step 1)
    rollback_log: list[str] = []

    def fail_shipment(ctx: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError("Carrier API unavailable")

    rollback_steps = [
        SagaStep(
            name="reserve_inventory",
            action=lambda ctx: {"reservation_id": "RES-300"},
            compensate=lambda ctx: rollback_log.append("compensate_inventory"),
        ),
        SagaStep(
            name="charge_payment",
            action=lambda ctx: {"payment_id": "PAY-300"},
            compensate=lambda ctx: rollback_log.append("compensate_payment"),
        ),
        SagaStep(
            name="dispatch_shipment",
            action=fail_shipment,
            compensate=lambda ctx: rollback_log.append("compensate_shipment"),
        ),
    ]
    res_comp = orchestrator.execute(
        saga_id="saga-003",
        idempotency_key="idem-order-300",
        steps=rollback_steps,
    )
    assert res_comp.status == SagaStatus.COMPENSATED
    assert res_comp.executed_steps == ["reserve_inventory", "charge_payment"]
    assert res_comp.compensated_steps == ["charge_payment", "reserve_inventory"]
    assert rollback_log == ["compensate_payment", "compensate_inventory"]
    assert res_comp.error_message is not None
    assert "Carrier API unavailable" in res_comp.error_message

    # 5. Crash recovery resumes interrupted RUNNING saga from persisted SQLite step logs
    resumed_calls: list[str] = []
    with orchestrator.conn:
        orchestrator.conn.execute(
            """
            INSERT INTO sagas (
                saga_id,idempotency_key, status, context_json,
                error_message, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, NULL, ?, ?)
            """,
            (
                "saga-004",
                "idem-order-400",
                SagaStatus.RUNNING.value,
                json.dumps({"order_id": "400", "reservation_id": "RES-400"}),
                time.time(),
                time.time(),
            ),
        )
        orchestrator.conn.execute(
            """
            INSERT INTO saga_step_logs (
                saga_id, step_index, step_name, phase, status,
                attempts, output_json, error_message, recorded_at
            )
            VALUES (?, 0, 'reserve_inventory', 'FORWARD', 'SUCCEEDED', 1, ?, NULL, ?)
            """,
            ("saga-004", json.dumps({"reservation_id": "RES-400"}), time.time()),
        )

    recovery_steps = [
        SagaStep(
            name="reserve_inventory",
            action=lambda ctx: resumed_calls.append("step0") or {},
        ),
        SagaStep(
            name="charge_payment",
            action=lambda ctx: resumed_calls.append("step1")
            or {"payment_id": f"PAY-{ctx['reservation_id']}"},
        ),
    ]
    res_recovered = orchestrator.execute(
        saga_id="saga-004",
        idempotency_key="idem-order-400",
        steps=recovery_steps,
    )
    assert res_recovered.status == SagaStatus.COMPLETED 
    assert resumed_calls == ["step1"]
    assert res_recovered.context["payment_id"] == "PAY-RES-400"

    # 6. Compensation failure escalates to FAILED_COMPENSATION
    broken_comp_steps = [
        SagaStep(
            name="charge_payment",
            action=lambda ctx: {"payment_id": "PAY-500"},
            compensate=lambda ctx: (_ for _ in ()).throw(
                RuntimeError("Refund endpoint 503")
            ),
        ),
        SagaStep(
            name="dispatch_shipment",
            action=fail_shipment,
        ),
    ]
    res_broken = orchestrator.execute(
        saga_id="saga-005",
        idempotency_key="idem-order-500",
        steps=broken_comp_steps,
    )
    assert res_broken.status == SagaStatus.FAILED_COMPENSATION
    assert res_broken.error_message is not None
    assert "Refund endpoint 503" in res_broken.error_message

    print("08_saga_orchestrator: all 6 assertions passed.")

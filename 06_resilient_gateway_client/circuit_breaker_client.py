from collections.abc import Callable 
from dataclasses import dataclass 
from enum import Enum 
import random 
import time 
from typing import Any 

class GatewayClientError(Exception):
    pass 

class CircuitOpenError(GatewayClientError):
    pass 

class UpstreamTransientError(GatewayClientError):
    pass 

class UpstreamPermanentError(GatewayClientError):
    pass 

class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

@dataclass(frozen=True, slots=True)
class GatewayResponse:
    status_code: int 
    body: dict[str, Any]
    attempts_used: int 

@dataclass
class ClientTelemetry:
    total_requests: int = 0
    succeeded_requests: int = 0 
    failed_requests: int = 0
    retry_attempts: int = 0
    short_circuited: int = 0 

class ResilientGatewayClient:
    def __init__(
        self, 
        service_name: str,
        failure_threshold: int = 3,
        recovery_timeout_sec: float = 15.0,
        half_open_success_threshold: int = 2, 
        max_retries: int = 2,
        base_backoff_sec: float = 0.5,
        seed: int = 42,
    ) -> None:
        self.service_name = service_name
        self.failure_threshold = failure_threshold 
        self.recovery_timeout_sec = recovery_timeout_sec 
        self.half_open_success_threshold = half_open_success_threshold
        self.max_retries = max_retries
        self.base_backoff_sec = base_backoff_sec 
        self._rng = random.Random(seed)
        self._state = CircuitState.CLOSED 
        self._consecutive_failures = 0 
        self._half_open_successes = 0 
        self._opened_at: float | None = None
        self.telemetry = ClientTelemetry()
        self.backoff_history: list[float] = []

    def current_state(self, now: float) -> CircuitState:
        if self._state == CircuitState.OPEN and self._opened_at is not None:
            if (now - self._opened_at) >= self.recovery_timeout_sec:
                self._state = CircuitState.HALF_OPEN 
                self._half_open_successes = 0
        return self._state

    def compute_backoff_sec(self, retry_index: int) -> float:
        cap = self.base_backoff_sec * (2 ** max(0, retry_index - 1))
        jitter = self._rng.uniform(0.5, 1.0)
        return round(cap * jitter, 4)

    def _record_success(self) -> None:
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_successes += 1
            if self._half_open_successes >= self.half_open_success_threshold:
                self._state = CircuitState.CLOSED 
                self._consecutive_failures = 0
                self._half_open_successes = 0
                self._opened_at = None 
        else:
            self._consecutive_failures = 0

    def _record_failure(self, now: float) -> None:
        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.OPEN
            self._opened_at = now
            self.half_open_successes = 0 
            self._consecutive_failures = self.failure_threshold 
            return

        self._consecutive_failures += 1
        if self._consecutive_failures >= self.failure_threshold:
            self._state = CircuitState.OPEN 
            self._opened_at = now

    def execute(
        self, 
        operation: Callable[[], dict[str, Any]],
        now: float,
    ) -> GatewayResponse:
        self.telemetry.total_requests += 1
        state = self.current_state(now)

        if state == CircuitState.OPEN:
            self.telemetry.short_circuited += 1
            self.telemetry.failed_requests += 1
            raise CircuitOpenError(f"Circuit OPEN for {self.service_name}")

        max_attempts = 1 if state == CircuitState.HALF_OPEN else (1 + self.max_retries)
        last_error: Exception | None = None

        for attempt in range(1, max_attempts + 1):
            try:
                payload = operation()
            except UpstreamPermanentError as exc:
                self.telemetry.failed_requests += 1
                raise exc
            except UpstreamTransientError as exc:
                last_error = exc
                self._record_failure(now)
                if self._state == CircuitState.OPEN:
                    break
                if attempt < max_attempts:
                    self.telemetry.retry_attempts += 1
                    delay = self.compute_backoff_sec(attempt)
                    self.backoff_history.append(delay)
            else:
                self._record_success()
                self.telemetry.succeeded_requests += 1
                return GatewayResponse(
                    status_code=200,
                    body=payload,
                    attempts_used=attempt,
                )

        self.telemetry.failed_requests += 1
        assert last_error is not None
        raise last_error

if __name__ == "__main__":
    client = ResilientGatewayClient(
        service_name="mpesa-daraja-gateway",
        failure_threshold=3,
        recovery_timeout_sec=15.0,
        half_open_success_threshold=2,
        max_retries=2,
        base_backoff_sec=0.5,
        seed=42,
    )

    ok_resp = client.execute(lambda: {"receipt": "QWE123"}, now=10.0)
    assert ok_resp.status_code == 200
    assert ok_resp.attempts_used == 1
    assert client.current_state(10.0) == CircuitState.CLOSED

    flaky_calls = {"count": 0}

    def flaky_op() -> dict[str, Any]:
        flaky_calls["count"] += 1
        if flaky_calls["count"] < 3:
            raise UpstreamTransientError("503 Gateway Timeout")
        return {"receipt": "RTY456"}

    recovered = client.execute(flaky_op, now=20.0)
    assert recovered.attempts_used == 3 
    assert client.telemetry.retry_attempts == 2
    assert len(client.backoff_history) == 2
    assert client.current_state(20.0) == CircuitState.CLOSED

    retries_before = client.telemetry.retry_attempts
    try:
        client.execute(
            lambda: (_ for _ in ()).throw(UpstreamPermanentError("400 Invalid MSISDN")),
            now=30.0,
        )
        raise AssertionError("Expected UpstreamPermanentError")
    except UpstreamPermanentError:
        pass
    assert client.telemetry.retry_attempts == retries_before
    assert client.current_state(30.0) == CircuitState.CLOSED

    try:
        client.execute(
            lambda: (_ for _ in ()).throw(UpstreamTransientError("502 Bad Gatewat")),
            now=100.0,
        )
        raise AssertionError("Expected UpstreamTransientError")
    except UpstreamTransientError:
        pass
    assert client.current_state(100.0) == CircuitState.OPEN

    probe_called = {"ran": False}
    try:
        client.execute(lambda: probe_called.update({"ran": True}) or {}, now=105.0)
        raise AssertionError("Expected CircuitOpenError")
    except CircuitOpenError:
        pass
    assert probe_called["ran"] is False
    assert client.telemetry.short_circuited == 1

    assert client.current_state(115.0) == CircuitState.HALF_OPEN
    p1 = client.execute(lambda: {"probe": 1}, now=115.0)
    assert p1.attempts_used == 1
    assert client.current_state(115.0) == CircuitState.HALF_OPEN 

    p2 = client.execute(lambda: {"probe": 2}, now=116.0)
    assert p2.attempts_used == 1
    assert client.current_state(116.0) == CircuitState.CLOSED

    try:
        client.execute(
            lambda: (_ for _ in ()).throw(UpstreamTransientError("504 Timeout")),
            now=200.0,
        )
    except UpstreamTransientError:
        pass 
    assert client.current_state(200.0) == CircuitState.OPEN
    assert client.current_state(215.0) == CircuitState.HALF_OPEN 

    try:
        client.execute(
            lambda: (_ for _ in ()).throw(UpstreamTransientError("504 Still Down")),
            now=215.0,
        )
    except UpstreamTransientError:
        pass 
    assert client.current_state(216.0) == CircuitState.OPEN 

    bench_client = ResilientGatewayClient(service_name="bench-gateway")
    start = time.perf_counter()
    for i in range(10_000):
        res = bench_client.execute(lambda: {"ok": True}, now=float(i))
        assert res.status_code == 200
    elapsed = time.perf_counter() - start
    assert bench_client.telemetry.succeeded_requests == 10_000
    assert elapsed < 1.0, f"Gateway client too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (10k gateway calls runtime: {elapsed * 1000:.2f} ms)")

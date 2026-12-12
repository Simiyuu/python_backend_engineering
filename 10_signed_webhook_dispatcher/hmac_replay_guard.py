from collections import OrderedDict 
from dataclasses import dataclass
import hashlib 
import hmac 
import json 
import time 
from typing import Any 

class WebhookSecurityError(Exception):
    pass

class MalformedSignatureHeaderError(WebhookSecurityError):
    pass 

class SignatureVerificationError(WebhookSecurityError):
    pass

class ReplayWindowError(WebhookSecurityError):
    pass

class DuplicateEventReplayError(WebhookSecurityError):
    pass

@dataclass(frozen=True, slots=True)
class SignedWebhookEnvelope:
    event_id: str
    timestamp: int 
    signature_header: str 
    canonical_body: str 

class SignedWebhookDispatcher:
    def __init__(
        self, 
        secret: bytes,
        max_skew_sec: int = 300,
        nonce_ttl_sec: int = 600,
    ) -> None:
        if not secret:
            raise ValueError("Webhook signing secret must not be empty")
        self.secret = secret 
        self.max_skew_sec = max_skew_sec 
        self.nonce_ttl_sec = nonce_ttl_sec 
        self._seen_events: OrderedDict[str, int] = OrderedDict()

    @staticmethod
    def canonicalize_payload(payload: dict[str, Any]) -> str:
        return json.dumps(payload, separators=(",", ":"), sort_keys=True)

    def _compute_digest(self, timestamp: int, event_id: str, canonical_body: str) -> str:
        signed_message = f"{timestamp}.{event_id}.{canonical_body}".encode("utf-8")
        return hmac.new(self.secret, signed_message, hashlib.sha256).hexdigest()

    def build_envelope(
        self,
        event_id: str ,
        payload: dict[str, Any],
        timestamp: int,
    ) -> SignedWebhookEnvelope:
        canonical_body = self.canonicalize_payload(payload)
        digest = self._compute_digest(timestamp, event_id, canonical_body)
        header = f"t={timestamp},v1={digest}"
        return SignedWebhookEnvelope(
            event_id=event_id,
            timestamp=timestamp,
            signature_header=header,
            canonical_body=canonical_body,
        )

    @staticmethod
    def parse_signature_header(header: str) -> tuple[int, str]:
        fields: dict[str, str] = {}
        for part in header.strip().split(","):
            if "=" not in part:
                raise MalformedSignatureHeaderError(f"Invalid header segment: {part}")
            key, val = part.split("=", 1)
            fields[key.strip()] = val.strip()

        raw_ts = fields.get("t")
        digest = fields.get("v1")
        if not raw_ts or not digest:
            raise MalformedSignatureHeaderError("Header must contain both 't' and 'v1'")

        try:
            timestamp = int(raw_ts)
        except ValueError as exc:
            raise MalformedSignatureHeaderError(f"Non-integer timestamp: {raw_ts}") from exc

        if timestamp <= 0 or len(digest) != 64:
            raise MalformedSignatureHeaderError("Invalid timestamp or SHA-256 hex digest length")

        return timestamp, digest

    def _evict_expired_nonces(self, current_time: int) -> None:
        while self._seen_events:
            oldest_id, oldest_ts = next(iter(self._seen_events.items()))
            if (current_time - oldest_ts) > self.nonce_ttl_sec:
                self._seen_events.pop(oldest_id)
            else:
                break

    def verify_and_consume(
        self, 
        signature_header: str,
        event_id: str,
        payload: dict[str, Any], 
        current_time: int,
    ) -> bool:
        timestamp, provided_digest = self.parse_signature_header(signature_header)

        if abs(current_time - timestamp) > self.max_skew_sec:
            raise ReplayWindowError(
                f"Timestamp {timestamp} outside allowed skew of {self.max_skew_sec}s"
            )
        
        canonical_body = self.canonicalize_payload(payload)
        expected_digest = self._compute_digest(timestamp, event_id, canonical_body)

        if not hmac.compare_digest(expected_digest, provided_digest):
            raise SignatureVerificationError("HMAC-SHA256 signature mismatch")

        self._evict_expired_nonces(current_time)

        if event_id in self._seen_events:
            raise DuplicateEventReplayError(f"Replay detected for event_id={event_id}")

        self._seen_events[event_id] = timestamp
        return True

    @staticmethod
    def compute_retry_delays(max_attempts: int = 4, base_delay_sec: int = 2) -> list[int]:
        return [base_delay_sec * (2**attempt) for attempt in range(max_attempts)]

if __name__ == "__main__":
    dispatcher = SignedWebhookDispatcher(
        secret=b"safaricom_daraja_secret_key_2026",
        max_skew_sec=300,
        nonce_ttl_sec=600,
    )
    base_ts = 1733980000
    sample_payload = {
        "tx_id": "MPESA9981",
        "amount": "1500.00",
        "msisdn": "2547123456798",
    }

    env_1 = dispatcher.build_envelope("EVT-001", sample_payload, timestamp=base_ts)
    assert (
        dispatcher.verify_and_consume(
            env_1.signature_header,
            "EVT-001",
            sample_payload,
            current_time=base_ts + 45,
        )
        is True
    )

    try:
        dispatcher.verify_and_consume(
            env_1.signature_header,
            "EVT-001",
            sample_payload,
            current_time=base_ts + 50,
        )
        raise AssertionError("Expected DuplicateEventReplayError")
    except DuplicateEventReplayError:
        pass

    tampered_payload = {
        "tx_id": "MPESA9981",
        "amount": "9500.00",
        "msisdn": "254712345678",
    }
    try:
        dispatcher.verify_and_consume(
            env_1.signature_header,
            "EVT-001",
            tampered_payload,
            current_time=base_ts + 50,
        )
        raise AssertionError("Expected SignatureVerificationError on tampered payload")
    except SignatureVerificationError:
        pass

    try:
        dispatcher.verify_and_consume(
            env_1.signature_header,
            "EVT-002",
            sample_payload,
            current_time=base_ts + 50,
        )
        raise AssertionError("Expected SignatureVerificationError on swapped event_id")
    except SignatureVerificationError:
        pass

    stale_env = dispatcher.build_envelope("EVT-003", sample_payload, timestamp=base_ts - 400)
    try:
        dispatcher.verify_and_consume(
            stale_env.signature_header,
            "EVT-003",
            sample_payload,
            current_time=base_ts,
        )
        raise AssertionError("Expected ReplayWindowError on stale timestamp")
    except ReplayWindowError:
        pass

    try:
        dispatcher.verify_and_consume(
            "t=invalid,v1=1234",
            "EVT-004",
            sample_payload,
            current_time=base_ts,
        )
        raise AssertionError("Expected MalformedSignatureHeaderError")
    except MalformedSignatureHeaderError:
        pass

    later_ts = base_ts + 650
    env_5 = dispatcher.build_envelope("EVT-005", sample_payload, timestamp=later_ts)
    assert (
        dispatcher.verify_and_consume(
            env_5.signature_header,
            "EVT-005",
            sample_payload,
            current_time=later_ts,
        )
        is True
    )
    assert "EVT-001" not in dispatcher._seen_events
    assert dispatcher.compute_retry_delays(max_attempts=4, base_delay_sec=2) == [2, 4, 8, 16]

    bench_ts = base_ts + 1000
    start = time.perf_counter()
    for i in range(20_000):
        evt_id = f"EVT-BENCH-{i:05d}"
        env = dispatcher.build_envelope(evt_id, sample_payload, timestamp=bench_ts)
        assert dispatcher.verify_and_consume(
            env.signature_header,
            evt_id,
            sample_payload,
            current_time=bench_ts,
        )
    elapsed = time.perf_counter() - start
    assert elapsed < 1.5, f"Webhook sign+verify too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (20k sign+verify runtime: {elapsed * 1000:.2f} ms)")
     
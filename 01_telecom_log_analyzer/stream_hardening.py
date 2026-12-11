from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass, field 
from decimal import Decimal, InvalidOperation
import time 

class LogIngestionError(Exception):
    pass

class MalformedFrameError(LogIngestionError):
    pass

class InvalidAmountError(LogIngestionError):
    pass

class TimestampSkewError(LogIngestionError):
    pass

@dataclass(frozen=True, slots=True)
class LogEvent:
    timestamp: int 
    msisdn: str
    event_type: str
    amount: Decimal 
    status: str

@dataclass(frozen=True)
class DeadLetterRecord:
    line_no: int
    raw_line: str
    error_type: str
    reason: str

@dataclass
class StreamSummary:
    valid_count: int = 0
    dead_letter_count: int = 0
    total_success_kes: Decimal = Decimal("0.00")
    flagged_msisdns: set[str] = field(default_factory=set)
    dead_letters: list[DeadLetterRecord] = field(default_factory=list)


class TelecomStreamProcessor:
    VALID_STATUSES: frozenset[str] = frozenset({"SUCCESS", "FAILED", "PENDING"})

    def __init__(self, burst_window_sec: int = 10, burst_threshold: int = 3) -> None:
        self.burst_window_sec = burst_window_sec
        self.burst_threshold = burst_threshold 

    def parse_record(self, raw_line: str) -> LogEvent:
        parts = raw_line.strip().split("|")
        if len(parts) != 5:
            raise MalformedFrameError(f"Expected 5 fields, got {len(parts)}")

        try:
            timestamp = int(parts[0].strip())
        except ValueError as exc:
            raise MalformedFrameError(f"Non-integer timestamp: {parts[0]}") from exc
        if timestamp <= 0:
            raise TimestampSkewError(f"Timestamp must be postive: {timestamp}")

        
        msisdn = parts[1].strip()
        if not (msisdn.startswith("254") and len(msisdn) == 12 and msisdn.isdigit()):
            raise MalformedFrameError(f"Invalid MSISDN format: {msisdn}")

        event_type = parts[2].strip().upper()
        if not event_type:
            raise MalformedFrameError(f"Unsupported status: {status}")
        
        status = parts[4].strip().upper()
        if status not in self.VALID_STATUSES:
            raise MalformedFrameError(f"Unsupported status: {status}")


        try:
            amount = Decimal(parts[3].strip())
        except InvalidOperation as exc:
            raise InvalidAmountError(f"Non-numeric amount: {parts[3]}") from exc
        if not amount.is_finite() or amount < Decimal("0.00"):
            raise InvalidAmountError(f"Negativeor non-finite amount: {amount}")

        return LogEvent(
            timestamp=timestamp,
            msisdn=msisdn,
            event_type=event_type,
            amount=amount,
            status=status,
        )

    def process_stream(self, lines: Iterable[str]) -> StreamSummary:
        summary = StreamSummary()
        windows: dict[str, deque[int]] = defaultdict(deque)

        for line_no, raw_line in enumerate(lines, start=1):
            try:
                event = self.parse_record(raw_line)
            except LogIngestionError as exc:
                summary.dead_letters.append(
                    DeadLetterRecord(
                        line_no=line_no,
                        raw_line=raw_line.strip(),
                        error_type=type(exc).__name__,
                        reason=str(exc),
                    )
                )
                summary.dead_letter_count += 1
                continue

            summary.valid_count += 1
            if event.status == "SUCCESS":
                summary.total_success_kes += event.amount

            dq = windows[event.msisdn]
            dq.append(event.timestamp)
            while dq and (event.timestamp - dq[0]) > self.burst_window_sec:
                dq.popleft()
            if len(dq) >= self.burst_threshold:
                summary.flagged_msisdns.add(event.msisdn)

        return summary

if __name__ == "__main__":
    processor = TelecomStreamProcessor(burst_window_sec=10, burst_threshold=3)
    sample_logs = [
        "1733850001|254712345678|P2P_TRANSFER|500.50|SUCCESS",
        "1733850004|254712345678|P2P_TRANSFER|250.25|SUCCESS",
        "1733850009|254712345678|P2P_TRANSFER|100.00|FAILED",
        "1733850010|254700111222|AIRTIME|50.00|SUCCESS",
        "1733850025|254700111222|AIRTIME|50.00|SUCCESS",
        "1733850036|254700111222|AIRTIME|50.00|SUCCESS",
        "1733850040|254712345678|BAD_FIELDS",
        "1733850041|0712345678|AIRTIME|100.00|SUCCESS",
        "1733850042|254712345678|AIRTIME|-20.00|SUCCESS",
        "0|254712345678|AIRTIME|20.00|SUCCESS",
    ]

    result = processor.process_stream(sample_logs)
    assert result.valid_count == 6
    assert result.dead_letter_count == 4
    assert result.total_success_kes == Decimal("900.75")
    assert result.flagged_msisdns == {"254712345678"}
    assert [d.error_type for d in result.dead_letters] == [
        "MalformedFrameError",
        "MalformedFrameError",
        "InvalidAmountError",
        "TimestampSkewError",
    ]

    stream_gen = (
        f"{1733850000 + i}|2547{i % 100_000_000:08d}|PAYBILL|10.00|SUCCESS"
        for i in range(50_000)
    )
    start = time.perf_counter()
    large_summary = processor.process_stream(stream_gen)
    elapsed = time.perf_counter() - start
    assert large_summary.valid_count == 50_000
    assert large_summary.total_success_kes == Decimal("500000.00")
    assert elapsed < 1.5, f"Stream processing too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (50k stream runtime: {elapsed * 1000:.2f} ms)")


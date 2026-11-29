from collections import Counter, deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
import csv

@dataclass
class AnalysisReport:
    total_rows: int = 0
    valid_rows: int = 0
    corrupted_rows: int = 0
    duplicate_rows: int = 0
    total_volume: float = 0.0
    status_counts: Counter = field(default_factory=Counter)
    type_volumes: Counter = field(default_factory=Counter)
    outage_windows: list[tuple[str, str]] = field(default_factory=list)

def stream_transactions(
    csv_path: Path, report: AnalysisReport | None = None
) -> Iterator[dict[str, str | float]]:
    """Yield validated, deduplicated transaction dicts in 0(1) memory."""
    seen_ids: set[str] = set()

    with csv_path.open(mode="r", encoding="utf-8", newline="") as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:
            if report is not None:
                report.total_rows += 1

            # 1. Defensive parsing of required fields and numeric amount
            try:
                tx_id = row["tx_id"]
                timestamp = row["timestamp"]
                tx_type = row["tx_type"]
                status = row["status"]
                if not tx_id or not timestamp or not tx_type or not status:
                    raise ValueError("Missing required string field")
                amount = float(row["amount"])
            except (ValueError, KeyError, TypeError):
                if report is not None:
                    report.corrupted_rows += 1
                continue

            # 2. 0(1) anti-replat deduplication (M-Pesa retry / SIEM log replay guard)
            if tx_id in seen_ids:
                if report is not None:
                    report.duplicate_rows += 1
                continue
            seen_ids.add(tx_id)

            if report is not None:
                report.valid_rows += 1

            yield {
                "tx_id": tx_id,
                "timestamp": timestamp,
                "tx_type": tx_type,
                "status": status,
                "amount": amount,
            }

def analyze_log_stream(
    csv_path: Path, window_size: int = 100, failure_threshold: float = 0.50
) -> AnalysisReport:
    """Stream through a CSV transaction log, aggregate metrics, and detect timeout spikes."""
    report = AnalysisReport()
    recent_window: deque[int] = deque(maxlen=window_size)
    recent_timeouts = 0
    in_outage = False
    current_outage_start: str | None = None
    last_timestamp: str | None = None

    for record in stream_transactions(csv_path, report=report):
        status = str(record["status"])
        tx_type = str(record["tx_type"])
        timestamp = str(record["timestamp"])
        amount = float(record["amount"])
        last_timestamp = timestamp

        # 3. Acumulate business metrics
        report.status_counts[status] += 1
        if status == "SUCCESS":
            report.total_volume += amount
            report.type_volumes[tx_type] += amount

        # 4. Maintain 0(1) sliding window of recent timeout flags
        is_timeout = 1 if status == "TIMEOUT_503" else 0
        if len(recent_window) == window_size:
            recent_timeouts -= recent_window[0]
        recent_window.append(is_timeout)
        recent_timeouts += is_timeout

        # 5. State machine for outage window start/recovery (with hysteresis)
        if len(recent_window) == window_size:
            failure_rate = recent_timeouts / window_size
            if failure_rate >= failure_threshold and not in_outage:
                in_outage = True
                current_outage_start = timestamp
            elif failure_rate < (failure_threshold * 0.5) and in_outage:
                in_outage = False
                if current_outage_start is not None:
                    report.outage_windows.append((current_outage_start, timestamp))
                current_outage_start = None

    # Close any outage still active at EOF
    if in_outage and current_outage_start is not None and last_timestamp is not None:
        report.outage_windows.append((current_outage_start, last_timestamp))

    return report

if __name__ == "__main__":
    data_file = Path(__file__).resolve().parent.parent / "data" / "transactions_100k.csv"
    summary = analyze_log_stream(data_file)

    print("=== TELECOM TRANSACTION LOG SUMMARY ===")
    print(f"Total Rows Processed : {summary.total_rows:,}")
    print(f"Valid Rows           : {summary.valid_rows:,}")
    print(f"Corrupted Rows       : {summary.corrupted_rows:,}")
    print(f"Duplicate Rows       : {summary.duplicate_rows:,}")
    print(f"Total Success Volume : KES {summary.total_volume:,.2f}")
    print("\nStatus Breakdown:")
    for status, count in summary.status_counts.most_common():
        print(f"  -{status:<26}: {count:,}")
    print("\nDetected Outage Windows (503 spike >= 50%):")
    for start_ts, end_ts in summary.outage_windows:
        print(f"   - From {start_ts} to {end_ts}")
        
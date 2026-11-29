# Project 01: Streaming Telecom Transaction Log Analyzer

A constant-memory Python streaming log processor, sliding-window outage detector, and performance profiler built for high-volume mobile-money and telecom transaction logs.

## Key Engineering Concepts
- **Constant-Memory Streaming (`yield` & `csv.DictReader`):** Generate and parses 100,000+ transaction records without loading datasets into RAM.
- **$0(1)$ Sliding-Window Anomaly Detection (`collections.deque`):** Detects `TIMEOUT_503` error spikes crossing configurable threshold with hysteresis recovery to prevent alert flapping.
- **Defensive Ingestion:** Isolates and counts malformed/corrupted records without halting stream processing.
- **CLI & Profiling (`argparse` & `cProfile`):** Supportssynthetic log generation, machine-readable JSON reporting, and throughput profiling.

## Usage
```bash
# Generate 100,000 synthetic transaction records
python 01_telecom_log_analyzer/src/cli.py generate --rows 100000 --output 01_telecom_log_analyzer/data/transactions_100k.csv

# Analyze log stream and output JSON summary
python 01_telecom_log_analyzer/src/cli.py analyze --input 01_telecom_log_analyzer/data/transactions_100k.csv --json

# Run cProfile throughput benchmark
python 01_telecom_log_analyzer/src/cli.py benchmark --input 01_telecom_log_analyzer/data/transactions_100k.csv

# Execute unit and CLI integration test suite 
pytest -v


## Streaming Architecture & Memory Benchmark

* **Constant-Memory Generator (`stream_transactions`):** Uses Python `yield` to stream CSV transaction records one row at a time instead of materializing the full dataset in memory.
* **Anti-Replay Deduplication (`seen_ids`):** Tracks processed `tx_id` keys in an $0(1)$ lookup `set` to block retired mobile-money transactions and replayed SIEM log entires.
* **Fault Isolation (`try/except`):** Quarantines malformed or corrupted rows without interrupting stream ingestion.

| Ingestion Strategy (100,000 Rows) | Peak Traced RAM (`tracemalloc`) | Reduction |
| :--- | :---: | :---: |
| Batch `list(csv.DictReader(...))` | 59,081.0 KB | Baseline |
| Generator `stream_transactions()` | 10,293.0 KB | **82.6% less RAM** |



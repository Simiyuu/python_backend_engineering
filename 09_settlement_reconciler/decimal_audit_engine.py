from collections.abc import Iterable 
from dataclasses import dataclass, field 
from decimal import Decimal, ROUND_HALF_UP 
from enum import Enum 
import time 

class ReconciliationStatus(str, Enum):
    MATCHED = "MATCHED"
    FEE_VARIANCE = "FEE_VARIANCE"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    MISSING_IN_CLEARING = "MISSSING_IN_CLEARING"
    UNEXPECTED_IN_CLEARING = "UNEXPECTED_IN_CLEARING"
    DUPLICATE_CLEARING = "DUPLICATE_CLEARING"

@dataclass(frozen=True, slots=True)
class LedgerEntry:
    tx_id: str
    msisdn: str 
    gross_amount: Decimal
    expected_fee: Decimal

@dataclass(frozen=True, slots=True)
class ClearingEntry:
    tx_id: str
    settled_amount: Decimal
    charged_fee: Decimal 

@dataclass(frozen=True, slots=True)
class AuditDiscrepancy:
    tx_id: str 
    status: ReconciliationStatus
    delta_amount: Decimal
    delta_fee: Decimal

@dataclass
class AuditReport:
    matched_count: int = 0
    discrepancy_count: int = 0
    total_ledger_kes: Decimal = Decimal("0.00")
    total_settled_kes: Decimal = Decimal("0.00")
    net_variance_kes: Decimal = Decimal("0.00")
    discrepancies: list[AuditDiscrepancy] = field(default_factory=list)

class SettlementAuditEngine:
    def __init__(self, fee_tolerance: Decimal = Decimal("0.05")) -> None:
        self.fee_tolerance = fee_tolerance

    @staticmethod
    def quantize_kes(value: Decimal) -> Decimal:
        return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    def reconcile(
        self,
        ledger: Iterable[LedgerEntry],
        clearing: Iterable[ClearingEntry],
    ) -> AuditReport:
        report = AuditReport()
        ledger_map: dict[str, LedgerEntry] = {}

        for entry in ledger:
            ledger_map[entry.tx_id] = entry
            report.total_ledger_kes += entry.gross_amount 

        seen_clearing: set[str] = set()

        for item in clearing:
            report.total_settled_kes += item.settled_amount

            if item.tx_id in seen_clearing:
                report.discrepancies.append(
                    AuditDiscrepancy(
                        tx_id=item.tx_id,
                        status=ReconciliationStatus.DUPLICATE_CLEARING,
                        delta_amount=self.quantize_kes(item.settled_amount),
                        delta_fee=self.quantize_kes(item.charged_fee),
                    )
                )
                report.discrepancy_count += 1
                continue

            seen_clearing.add(item.tx_id)

            led = ledger_map.get(item.tx_id)
            if led is None:
                report.discrepancies.append(
                    AuditDiscrepancy(
                        tx_id=item.tx_id,
                        status=ReconciliationStatus.UNEXPECTED_IN_CLEARING,
                        delta_amount=self.quantize_kes(item.settled_amount),
                        delta_fee=self.quantize_kes(item.charged_fee),
                    )
                )
                report.discrepancy_count += 1
                continue

            amount_diff = self.quantize_kes(item.settled_amount - led.gross_amount)
            fee_diff = self.quantize_kes(item.charged_fee - led.expected_fee)

            if amount_diff != Decimal("0.0"):
                report.discrepancies.append(
                    AuditDiscrepancy(
                        tx_id=item.tx_id,
                        status=ReconciliationStatus.AMOUNT_MISMATCH,
                        delta_amount=amount_diff,
                        delta_fee=fee_diff,
                    )
                )
                report.discrepancy_count += 1
            elif abs(fee_diff) > self.fee_tolerance:
                report.discrepancies.append(
                    AuditDiscrepancy(
                        tx_id=item.tx_id,
                        status=ReconciliationStatus.FEE_VARIANCE,
                        delta_amount=amount_diff,
                        delta_fee=fee_diff,
                    )
                )
                report.discrepancy_count += 1
            else:
                report.matched_count += 1

        for tx_id, led in ledger_map.items():
            if tx_id not in seen_clearing:
                report.discrepancies.append(
                    AuditDiscrepancy(
                        tx_id=tx_id,
                        status=ReconciliationStatus.MISSING_IN_CLEARING,
                        delta_amount=self.quantize_kes(-led.gross_amount),
                        delta_fee=self.quantize_kes(-led.expected_fee),
                    )
                )
                report.discrepancy_count += 1

        report.total_ledger_kes = self.quantize_kes(report.total_ledger_kes)
        report.total_settled_kes = self.quantize_kes(report.total_settled_kes)
        report.net_variance_kes = self.quantize_kes(
            report.total_settled_kes - report.total_ledger_kes
        )
        return report

if __name__ == "__main__":
    engine = SettlementAuditEngine(fee_tolerance=Decimal("0.05"))

    sample_ledger = [
        LedgerEntry("TX001", "254712345678", Decimal("1000.00"), Decimal("15.00")),
        LedgerEntry("TX002", "254712345679", Decimal("500.00"), Decimal("10.00")),
        LedgerEntry("TX003", "254712345680", Decimal("500.00"), Decimal("10.00")),
        LedgerEntry("TX004", "254712345681", Decimal("2000.00"), Decimal("25.00")),
        LedgerEntry("TX005", "254712345682", Decimal("750.00"), Decimal("12.00")),
    ]

    sample_clearing = [
        ClearingEntry("TX001", Decimal("1000.00"), Decimal("15.00")),
        ClearingEntry("TX002", Decimal("500.00"), Decimal("10.03")),
        ClearingEntry("TX003", Decimal("500.00"), Decimal("10.50")),
        ClearingEntry("TX004", Decimal("1950.00"), Decimal("25.00")),
        ClearingEntry("TX001", Decimal("1000.00"), Decimal("15.00")),
        ClearingEntry("TX999", Decimal("300.00"), Decimal("5.00")),
    ]

    report = engine.reconcile(sample_ledger, sample_clearing)
    assert report.matched_count == 2
    assert report.discrepancy_count == 5
    assert report.total_ledger_kes == Decimal("4750.00")
    assert report.total_settled_kes == Decimal("5250.00")
    assert report.net_variance_kes == Decimal("500.00")
    assert [d.status for d in report.discrepancies] == [
        ReconciliationStatus.FEE_VARIANCE,
        ReconciliationStatus.AMOUNT_MISMATCH,
        ReconciliationStatus.DUPLICATE_CLEARING,
        ReconciliationStatus.UNEXPECTED_IN_CLEARING,
        ReconciliationStatus.MISSING_IN_CLEARING,
    ]

    large_ledger = [
        LedgerEntry(f"TX{i:06d}", "254700000001", Decimal("250.00"), Decimal("2.50"))
        for i in range(50_000)
    ]
    large_clearing = [
        ClearingEntry(f"TX{i:06d}", Decimal("250.00"), Decimal("2.50"))
        for i in range(50_000)
    ]
    
    start = time.perf_counter()
    large_report = engine.reconcile(large_ledger, large_clearing)
    elapsed = time.perf_counter() - start
    assert large_report.matched_count == 50_000
    assert large_report.discrepancy_count == 0 
    assert large_report.net_variance_kes == Decimal("0.00")
    assert elapsed < 1.5, f"Reconciliation too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (50k reconciliation runtime: {elapsed * 1000:.2f} ms)")

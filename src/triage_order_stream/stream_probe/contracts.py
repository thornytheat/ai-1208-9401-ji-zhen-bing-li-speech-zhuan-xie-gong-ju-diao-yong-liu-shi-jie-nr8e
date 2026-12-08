from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class CanonicalStreamOutcome:
    narration_text: str
    approved_orders: tuple[tuple[str, str, str, float, str, str, str], ...]
    dose_alerts: tuple[tuple[str, str, str], ...]
    quarantine_codes: tuple[str, ...]
    utf8_error_codes: tuple[str, ...]
    cumulative_doses: dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "narration_text": self.narration_text,
            "approved_orders": [list(o) for o in self.approved_orders],
            "dose_alerts": [list(a) for a in self.dose_alerts],
            "quarantine_codes": list(self.quarantine_codes),
            "utf8_error_codes": list(self.utf8_error_codes),
            "cumulative_doses": dict(self.cumulative_doses),
        }


@dataclass(frozen=True)
class SplitEquivalenceReport:
    equivalent: bool
    payload_bytes: int
    strategies_tested: tuple[str, ...]
    mismatches: tuple[str, ...]
    baseline: CanonicalStreamOutcome

    def to_dict(self) -> dict[str, Any]:
        return {
            "equivalent": self.equivalent,
            "payload_bytes": self.payload_bytes,
            "strategies_tested": list(self.strategies_tested),
            "mismatches": list(self.mismatches),
            "approved_order_count": len(self.baseline.approved_orders),
            "quarantine_count": len(self.baseline.quarantine_codes),
        }


@dataclass(frozen=True)
class BenchmarkReport:
    chunks_processed: int
    total_bytes: int
    approved_orders: int
    quarantined_events: int
    elapsed_ms: float
    chunks_per_sec: float
    bytes_per_sec: float
    p50_chunk_ms: float
    p95_chunk_ms: float
    p99_chunk_ms: float
    peak_memory_bytes: int
    current_memory_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunks_processed": self.chunks_processed,
            "total_bytes": self.total_bytes,
            "approved_orders": self.approved_orders,
            "quarantined_events": self.quarantined_events,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "chunks_per_sec": round(self.chunks_per_sec, 2),
            "bytes_per_sec": round(self.bytes_per_sec, 2),
            "p50_chunk_ms": round(self.p50_chunk_ms, 4),
            "p95_chunk_ms": round(self.p95_chunk_ms, 4),
            "p99_chunk_ms": round(self.p99_chunk_ms, 4),
            "peak_memory_bytes": self.peak_memory_bytes,
            "current_memory_bytes": self.current_memory_bytes,
        }


@dataclass(frozen=True)
class ResumeBenchmarkReport:
    beds: int
    baseline_history_orders_per_bed: int
    doubled_history_orders_per_bed: int
    baseline_p50_first_adjudication_ms: float
    resume_p50_first_adjudication_ms: float
    p50_growth_ratio: float
    baseline_peak_memory_bytes: int
    resume_peak_memory_bytes: int
    memory_growth_ratio: float
    budget_ratio_limit: float
    within_budget: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "beds": self.beds,
            "baseline_history_orders_per_bed": self.baseline_history_orders_per_bed,
            "doubled_history_orders_per_bed": self.doubled_history_orders_per_bed,
            "baseline_p50_first_adjudication_ms": round(
                self.baseline_p50_first_adjudication_ms, 4
            ),
            "resume_p50_first_adjudication_ms": round(
                self.resume_p50_first_adjudication_ms, 4
            ),
            "p50_growth_ratio": round(self.p50_growth_ratio, 4),
            "baseline_peak_memory_bytes": self.baseline_peak_memory_bytes,
            "resume_peak_memory_bytes": self.resume_peak_memory_bytes,
            "memory_growth_ratio": round(self.memory_growth_ratio, 4),
            "budget_ratio_limit": self.budget_ratio_limit,
            "within_budget": self.within_budget,
        }


@dataclass(frozen=True)
class FuzzCaseResult:
    case_name: str
    passed: bool
    split_equivalent: bool
    quarantine_codes: tuple[str, ...]
    utf8_error_codes: tuple[str, ...]
    approved_orders: int
    recovered_after_fault: bool
    detail: str = ""


@dataclass(frozen=True)
class FuzzReport:
    total_cases: int
    passed_cases: int
    failed_cases: int
    total_quarantined: int
    distinct_error_codes: tuple[str, ...]
    cases: tuple[FuzzCaseResult, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_cases": self.total_cases,
            "passed_cases": self.passed_cases,
            "failed_cases": self.failed_cases,
            "total_quarantined": self.total_quarantined,
            "distinct_error_codes": list(self.distinct_error_codes),
            "cases": [
                {
                    "case_name": c.case_name,
                    "passed": c.passed,
                    "split_equivalent": c.split_equivalent,
                    "quarantine_codes": list(c.quarantine_codes),
                    "utf8_error_codes": list(c.utf8_error_codes),
                    "approved_orders": c.approved_orders,
                    "recovered_after_fault": c.recovered_after_fault,
                    "detail": c.detail,
                }
                for c in self.cases
            ],
        }

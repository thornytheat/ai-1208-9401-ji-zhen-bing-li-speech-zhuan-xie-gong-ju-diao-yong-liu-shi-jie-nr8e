from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class LedgerErrorCode(str, Enum):
    NONE = ""
    ERR_VERSION_CONFLICT = "ERR_VERSION_CONFLICT"
    ERR_STALE_FORMULARY = "ERR_STALE_FORMULARY"
    ERR_VERSION_NOT_FOUND = "ERR_VERSION_NOT_FOUND"
    ERR_SESSION_NOT_FOUND = "ERR_SESSION_NOT_FOUND"
    ERR_INVALID_FORMULARY = "ERR_INVALID_FORMULARY"


class FormularyConflictError(RuntimeError):
    def __init__(self, code: LedgerErrorCode, message: str, current_version: int = 0) -> None:
        super().__init__(message)
        self.error_code = code
        self.current_version = current_version


@dataclass(frozen=True)
class DrugSafetyRule:
    drug_key: str
    aliases: tuple[str, ...]
    canonical_unit: str
    max_single_dose: float
    max_cumulative_dose: float
    max_dose_per_kg: float
    forbidden_routes: tuple[str, ...] = ()
    allowed_routes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "drug_key": self.drug_key,
            "aliases": list(self.aliases),
            "canonical_unit": self.canonical_unit,
            "max_single_dose": self.max_single_dose,
            "max_cumulative_dose": self.max_cumulative_dose,
            "max_dose_per_kg": self.max_dose_per_kg,
            "forbidden_routes": list(self.forbidden_routes),
            "allowed_routes": list(self.allowed_routes),
        }

    @classmethod
    def from_dict(cls, drug_key: str, data: dict[str, Any]) -> DrugSafetyRule:
        return cls(
            drug_key=drug_key,
            aliases=tuple(str(a).strip().lower() for a in data.get("aliases", ())),
            canonical_unit=str(data["canonical_unit"]).strip().lower(),
            max_single_dose=float(data["max_single_dose"]),
            max_cumulative_dose=float(data["max_cumulative_dose"]),
            max_dose_per_kg=float(data["max_dose_per_kg"]),
            forbidden_routes=tuple(str(r).strip().lower() for r in data.get("forbidden_routes", ())),
            allowed_routes=tuple(str(r).strip().lower() for r in data.get("allowed_routes", ())),
        )


@dataclass(frozen=True)
class FormularyVersion:
    version_num: int
    version_label: str
    is_active: bool
    rules: dict[str, DrugSafetyRule]
    checksum: str
    created_at: str
    rolled_back_from: Optional[int] = None

    def resolve_drug_rule(self, raw_drug: str) -> Optional[DrugSafetyRule]:
        norm = raw_drug.strip().lower()
        if not norm:
            return None
        if norm in self.rules:
            return self.rules[norm]
        for rule in self.rules.values():
            if norm in rule.aliases:
                return rule
        return None


@dataclass(frozen=True)
class OrderCommitRecord:
    order_id: str
    session_id: str
    idempotency_key: str
    tool_name: str
    formulary_version_num: int
    drug_key: str
    canonical_dose: float
    canonical_unit: str
    route: str
    decision: str
    payload_json: str
    committed_at: str


@dataclass(frozen=True)
class OrderCommitResult:
    committed: bool
    idempotent_replay: bool
    error_code: LedgerErrorCode
    reason: str
    record: Optional[OrderCommitRecord] = None
    active_formulary_version: int = 0


@dataclass(frozen=True)
class SessionCheckpoint:
    session_id: str
    ward_bed: str
    patient_weight_kg: float
    formulary_version_num: int
    status: str
    last_seq: int
    byte_offset: int
    codepoint_offset: int
    extra_state: dict[str, Any] = field(default_factory=dict)
    updated_at: str = ""


@dataclass(frozen=True)
class QuarantineAuditRow:
    quarantine_id: str
    session_id: str
    formulary_version_num: int
    error_code: str
    disposition: str
    reason: str
    excerpt: str
    codepoint_offset: int
    recorded_at: str

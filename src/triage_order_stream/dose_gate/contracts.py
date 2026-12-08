from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class EmitBufferPolicy(str, Enum):
    IMMEDIATE_STREAM = "IMMEDIATE_STREAM"
    BUFFER_FULL_FRAME = "BUFFER_FULL_FRAME"
    HOLD_STALE_VERSION = "HOLD_STALE_VERSION"


class GateDecision(str, Enum):
    APPROVE_IMMEDIATE = "APPROVE_IMMEDIATE"
    APPROVE_BUFFERED = "APPROVE_BUFFERED"
    BLOCK_QUARANTINE = "BLOCK_QUARANTINE"


class GateErrorCode(str, Enum):
    NONE = ""
    ERR_STALE_FORMULARY = "ERR_STALE_FORMULARY"
    ERR_INJECTION_DETECTED = "ERR_INJECTION_DETECTED"
    ERR_UNKNOWN_TOOL = "ERR_UNKNOWN_TOOL"
    ERR_MISSING_DRUG = "ERR_MISSING_DRUG"
    ERR_DOSE_INVALID = "ERR_DOSE_INVALID"
    ERR_UNIT_INCOMPATIBLE = "ERR_UNIT_INCOMPATIBLE"
    ERR_ROUTE_FORBIDDEN = "ERR_ROUTE_FORBIDDEN"
    ERR_DOSE_SINGLE_EXCEEDED = "ERR_DOSE_SINGLE_EXCEEDED"
    ERR_DOSE_WEIGHT_EXCEEDED = "ERR_DOSE_WEIGHT_EXCEEDED"
    ERR_DOSE_CUMULATIVE_EXCEEDED = "ERR_DOSE_CUMULATIVE_EXCEEDED"


@dataclass(frozen=True)
class NormalizedDose:
    raw_value: float
    raw_unit: str
    canonical_value: float
    canonical_unit: str


@dataclass(frozen=True)
class GateVerdict:
    session_id: str
    order_id: str
    tool_name: str
    decision: GateDecision
    policy: EmitBufferPolicy
    error_code: GateErrorCode
    reason: str
    formulary_version_num: int
    is_high_risk: bool = False
    drug_key: str = ""
    canonical_dose: float = 0.0
    canonical_unit: str = ""
    route: str = ""
    projected_cumulative_dose: float = 0.0
    codepoint_offset: int = 0
    sanitized_payload: dict[str, Any] = field(default_factory=dict)
    normalized_dose: Optional[NormalizedDose] = None

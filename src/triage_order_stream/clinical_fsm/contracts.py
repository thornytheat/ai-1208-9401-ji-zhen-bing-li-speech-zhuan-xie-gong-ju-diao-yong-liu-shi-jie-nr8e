from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FsmState(str, Enum):
    NARRATION = "NARRATION"
    IN_TOOL_BODY = "IN_TOOL_BODY"
    IN_NESTED_SUBTAG = "IN_NESTED_SUBTAG"
    RESYNC_PENDING = "RESYNC_PENDING"
    CLOSED = "CLOSED"


class FsmErrorCode(str, Enum):
    NONE = ""
    ERR_FSM_LEX_FAULT = "ERR_FSM_LEX_FAULT"
    ERR_FSM_MISSING_ATTR = "ERR_FSM_MISSING_ATTR"
    ERR_FSM_UNKNOWN_TAG = "ERR_FSM_UNKNOWN_TAG"
    ERR_FSM_UNEXPECTED_CLOSE = "ERR_FSM_UNEXPECTED_CLOSE"
    ERR_FSM_MISMATCHED_CLOSE = "ERR_FSM_MISMATCHED_CLOSE"
    ERR_FSM_UNCLOSED_TOOL = "ERR_FSM_UNCLOSED_TOOL"
    ERR_FSM_NESTING_OVERFLOW = "ERR_FSM_NESTING_OVERFLOW"
    ERR_FSM_PAYLOAD_OVERFLOW = "ERR_FSM_PAYLOAD_OVERFLOW"
    ERR_FSM_MALFORMED_BODY = "ERR_FSM_MALFORMED_BODY"
    ERR_FSM_TRUNCATED_EOF = "ERR_FSM_TRUNCATED_EOF"
    ERR_FSM_CLOSED_STREAM = "ERR_FSM_CLOSED_STREAM"


@dataclass(frozen=True)
class FsmConfig:
    max_nesting_depth: int = 4
    max_frame_payload_chars: int = 8192

    def validate(self) -> None:
        if self.max_nesting_depth < 1:
            raise ValueError("max_nesting_depth must be >= 1")
        if self.max_frame_payload_chars < 64:
            raise ValueError("max_frame_payload_chars must be >= 64")


@dataclass(frozen=True)
class NarrationSegment:
    session_id: str
    text: str
    start_cp: int
    end_cp: int


@dataclass(frozen=True)
class ToolOpenedSignal:
    session_id: str
    tool_name: str
    order_id: str
    priority: str
    formulary_version_num: int
    start_cp: int


@dataclass(frozen=True)
class ClinicalToolFrame:
    session_id: str
    frame_seq: int
    tool_name: str
    order_id: str
    priority: str
    formulary_version_num: int
    attrs: dict[str, str]
    payload: dict[str, Any]
    raw_body: str
    start_cp: int
    end_cp: int


@dataclass(frozen=True)
class DoseAlertFrame:
    session_id: str
    drug: str
    severity: str
    message: str
    formulary_version_num: int
    attrs: dict[str, str]
    start_cp: int
    end_cp: int


@dataclass(frozen=True)
class FsmAnomaly:
    session_id: str
    error_code: FsmErrorCode
    reason: str
    formulary_version_num: int
    start_cp: int
    end_cp: int
    raw_excerpt: str = ""
    recoverable: bool = True


@dataclass
class FsmStepResult:
    narrations: list[NarrationSegment] = field(default_factory=list)
    opened_signals: list[ToolOpenedSignal] = field(default_factory=list)
    tool_frames: list[ClinicalToolFrame] = field(default_factory=list)
    dose_alerts: list[DoseAlertFrame] = field(default_factory=list)
    anomalies: list[FsmAnomaly] = field(default_factory=list)
    state: FsmState = FsmState.NARRATION

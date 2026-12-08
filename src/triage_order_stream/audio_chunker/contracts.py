from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class SessionStreamState(str, Enum):
    OPEN = "OPEN"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    EXHAUSTED = "EXHAUSTED"


class ChunkIngressDecision(str, Enum):
    ACCEPTED = "ACCEPTED"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    REJECTED = "REJECTED"


class ChunkErrorCode(str, Enum):
    NONE = ""
    ERR_SESSION_NOT_FOUND = "ERR_SESSION_NOT_FOUND"
    ERR_SESSION_EXISTS = "ERR_SESSION_EXISTS"
    ERR_SESSION_CLOSED = "ERR_SESSION_CLOSED"
    ERR_MAX_SESSIONS = "ERR_MAX_SESSIONS"
    ERR_CHUNK_BUDGET = "ERR_CHUNK_BUDGET"
    ERR_SESSION_BUDGET = "ERR_SESSION_BUDGET"
    ERR_GLOBAL_BUDGET = "ERR_GLOBAL_BUDGET"
    ERR_SEQ_DUPLICATE = "ERR_SEQ_DUPLICATE"
    ERR_SEQ_OUT_OF_ORDER = "ERR_SEQ_OUT_OF_ORDER"
    ERR_SEQ_NEGATIVE = "ERR_SEQ_NEGATIVE"


@dataclass(frozen=True)
class ChunkIntakeConfig:
    max_chunk_bytes: int = 16384
    max_session_bytes: int = 262144
    max_global_bytes: int = 2097152
    max_active_sessions: int = 64
    window_history_size: int = 32

    def validate(self) -> None:
        if self.max_chunk_bytes <= 0:
            raise ValueError("max_chunk_bytes must be positive")
        if self.max_session_bytes < self.max_chunk_bytes:
            raise ValueError("max_session_bytes must be >= max_chunk_bytes")
        if self.max_global_bytes < self.max_session_bytes:
            raise ValueError("max_global_bytes must be >= max_session_bytes")
        if self.max_active_sessions <= 0:
            raise ValueError("max_active_sessions must be positive")
        if self.window_history_size <= 0:
            raise ValueError("window_history_size must be positive")


@dataclass(frozen=True)
class ChunkReceipt:
    session_id: str
    seq: int
    decision: ChunkIngressDecision
    error_code: ChunkErrorCode
    reason: str
    byte_length: int
    session_total_bytes: int
    global_active_bytes: int
    expected_next_seq: int
    is_eof: bool
    payload: bytes = b""


@dataclass
class SessionBudgetSnapshot:
    session_id: str
    ward_bed: str
    state: SessionStreamState
    expected_next_seq: int
    accepted_chunks: int
    duplicate_chunks: int
    rejected_chunks: int
    total_bytes: int
    remaining_session_bytes: int
    recent_chunk_sizes: list[int] = field(default_factory=list)
    peak_chunk_bytes: int = 0

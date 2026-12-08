from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class QuarantineDisposition(str, Enum):
    QUARANTINED_MALFORMED = "QUARANTINED_MALFORMED"
    QUARANTINED_EOF_TRUNCATED = "QUARANTINED_EOF_TRUNCATED"
    QUARANTINED_DOSE_BLOCKED = "QUARANTINED_DOSE_BLOCKED"
    QUARANTINED_INJECTION = "QUARANTINED_INJECTION"
    QUARANTINED_STALE_VERSION = "QUARANTINED_STALE_VERSION"
    QUARANTINED_SESSION_ABORTED = "QUARANTINED_SESSION_ABORTED"


class ResyncAction(str, Enum):
    CONTINUE_STREAM = "CONTINUE_STREAM"
    RESET_TO_NARRATION = "RESET_TO_NARRATION"
    CLOSE_SESSION = "CLOSE_SESSION"


@dataclass(frozen=True)
class QuarantineRecord:
    quarantine_id: str
    session_id: str
    formulary_version_num: int
    error_code: str
    disposition: QuarantineDisposition
    resync_action: ResyncAction
    reason: str
    excerpt: str
    codepoint_offset: int
    order_id: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "quarantine_id": self.quarantine_id,
            "session_id": self.session_id,
            "formulary_version_num": self.formulary_version_num,
            "error_code": self.error_code,
            "disposition": self.disposition.value,
            "resync_action": self.resync_action.value,
            "reason": self.reason,
            "excerpt": self.excerpt,
            "codepoint_offset": self.codepoint_offset,
            "order_id": self.order_id,
        }


@dataclass(frozen=True)
class QuarantineSummary:
    total_quarantined: int
    by_disposition: dict[str, int] = field(default_factory=dict)
    by_error_code: dict[str, int] = field(default_factory=dict)
    resync_resets: int = 0
    stream_continuations: int = 0
    closed_aborts: int = 0

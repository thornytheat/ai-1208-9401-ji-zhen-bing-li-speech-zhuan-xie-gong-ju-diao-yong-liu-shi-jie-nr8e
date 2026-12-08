from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Utf8ErrorCode(str, Enum):
    NONE = ""
    ERR_UTF8_LONE_CONTINUATION = "ERR_UTF8_LONE_CONTINUATION"
    ERR_UTF8_INVALID_LEAD = "ERR_UTF8_INVALID_LEAD"
    ERR_UTF8_OVERLONG = "ERR_UTF8_OVERLONG"
    ERR_UTF8_SURROGATE = "ERR_UTF8_SURROGATE"
    ERR_UTF8_OUT_OF_RANGE = "ERR_UTF8_OUT_OF_RANGE"
    ERR_UTF8_TRUNCATED_SEQ = "ERR_UTF8_TRUNCATED_SEQ"
    ERR_UTF8_TRUNCATED_EOF = "ERR_UTF8_TRUNCATED_EOF"


@dataclass(frozen=True)
class DecodedSpan:
    text: str
    start_byte: int
    end_byte: int
    start_codepoint: int
    end_codepoint: int


@dataclass(frozen=True)
class Utf8Issue:
    error_code: Utf8ErrorCode
    byte_offset: int
    codepoint_offset: int
    raw_hex: str
    message: str


@dataclass(frozen=True)
class StitcherCursor:
    total_bytes_consumed: int
    total_codepoints_emitted: int
    pending_bytes_hex: str
    bom_stripped: bool
    error_count: int


@dataclass
class StitchResult:
    text: str
    spans: list[DecodedSpan] = field(default_factory=list)
    issues: list[Utf8Issue] = field(default_factory=list)
    bom_stripped: bool = False
    cursor: StitcherCursor = field(
        default_factory=lambda: StitcherCursor(0, 0, "", False, 0)
    )

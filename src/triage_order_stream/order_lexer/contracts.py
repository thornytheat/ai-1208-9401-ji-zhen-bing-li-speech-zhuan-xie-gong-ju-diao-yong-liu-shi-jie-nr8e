from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class LexTokenKind(str, Enum):
    TEXT = "TEXT"
    OPEN_TAG = "OPEN_TAG"
    CLOSE_TAG = "CLOSE_TAG"
    SELF_CLOSING_TAG = "SELF_CLOSING_TAG"
    LEX_ERROR = "LEX_ERROR"


class LexErrorCode(str, Enum):
    NONE = ""
    ERR_LEX_INVALID_TAG_NAME = "ERR_LEX_INVALID_TAG_NAME"
    ERR_LEX_UNCLOSED_TAG = "ERR_LEX_UNCLOSED_TAG"
    ERR_LEX_UNQUOTED_ATTR = "ERR_LEX_UNQUOTED_ATTR"
    ERR_LEX_MALFORMED_ATTR = "ERR_LEX_MALFORMED_ATTR"
    ERR_LEX_ATTR_LIMIT = "ERR_LEX_ATTR_LIMIT"
    ERR_LEX_BUFFER_OVERFLOW = "ERR_LEX_BUFFER_OVERFLOW"
    ERR_LEX_TRUNCATED_TAG = "ERR_LEX_TRUNCATED_TAG"
    ERR_LEX_BAD_SELF_CLOSE = "ERR_LEX_BAD_SELF_CLOSE"


class LexerState(str, Enum):
    TEXT = "TEXT"
    ENTITY_IN_TEXT = "ENTITY_IN_TEXT"
    TAG_OPEN = "TAG_OPEN"
    TAG_NAME = "TAG_NAME"
    CLOSE_TAG_NAME = "CLOSE_TAG_NAME"
    CLOSE_TAG_WS = "CLOSE_TAG_WS"
    ATTR_SEEK = "ATTR_SEEK"
    ATTR_NAME = "ATTR_NAME"
    ATTR_AFTER_NAME = "ATTR_AFTER_NAME"
    ATTR_VALUE_START = "ATTR_VALUE_START"
    ATTR_VALUE_QUOTED = "ATTR_VALUE_QUOTED"
    ATTR_VALUE_ESCAPE = "ATTR_VALUE_ESCAPE"
    ENTITY_IN_ATTR = "ENTITY_IN_ATTR"
    SELF_CLOSE_EXPECT_GT = "SELF_CLOSE_EXPECT_GT"
    SKIP_BAD_TAG = "SKIP_BAD_TAG"


@dataclass(frozen=True)
class LexerConfig:
    max_tag_buffer_chars: int = 4096
    max_attr_count: int = 16
    max_entity_len: int = 10

    def validate(self) -> None:
        if self.max_tag_buffer_chars < 64:
            raise ValueError("max_tag_buffer_chars must be >= 64")
        if self.max_attr_count < 1:
            raise ValueError("max_attr_count must be >= 1")
        if self.max_entity_len < 6:
            raise ValueError("max_entity_len must be >= 6")


@dataclass(frozen=True)
class LexToken:
    kind: LexTokenKind
    start_cp: int
    end_cp: int
    text: str = ""
    tag_name: str = ""
    attrs: dict[str, str] = field(default_factory=dict)
    raw: str = ""
    error_code: LexErrorCode = LexErrorCode.NONE
    error_detail: str = ""

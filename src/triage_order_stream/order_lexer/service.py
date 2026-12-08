from __future__ import annotations

from typing import Any, Optional

from .contracts import (
    LexErrorCode,
    LexToken,
    LexTokenKind,
    LexerConfig,
    LexerState,
)

_ENTITIES: dict[str, str] = {
    "lt": "<",
    "gt": ">",
    "amp": "&",
    "quot": '"',
    "apos": "'",
}

_ESCAPES: dict[str, str] = {
    '"': '"',
    "'": "'",
    "\\": "\\",
    "n": "\n",
    "t": "\t",
    "r": "\r",
}


class IncrementalOrderLexer:
    """Character-by-character incremental lexer invariant to arbitrary chunk cuts."""

    def __init__(self, config: Optional[LexerConfig] = None) -> None:
        self._config = config or LexerConfig()
        self._config.validate()
        self._state: LexerState = LexerState.TEXT
        self._cp_offset: int = 0

        self._text_buf: list[str] = []
        self._text_start_cp: int = 0

        self._entity_buf: list[str] = []
        self._tag_raw: list[str] = []
        self._tag_start_cp: int = 0
        self._tag_name_buf: list[str] = []
        self._attrs: dict[str, str] = {}
        self._attr_name_buf: list[str] = []
        self._attr_val_buf: list[str] = []
        self._quote_char: str = ""
        self._bad_tag_code: LexErrorCode = LexErrorCode.NONE
        self._bad_tag_detail: str = ""

    @property
    def state(self) -> LexerState:
        return self._state

    @property
    def codepoint_offset(self) -> int:
        return self._cp_offset

    def feed(self, text: str, is_eof: bool = False) -> list[LexToken]:
        tokens: list[LexToken] = []
        idx = 0
        length = len(text)
        while idx < length:
            ch = text[idx]
            cur_cp = self._cp_offset
            self._cp_offset += 1
            idx += 1

            reprocess = self._step_char(ch, cur_cp, tokens)
            if reprocess:
                idx -= 1
                self._cp_offset -= 1

        # Flush accumulated prose at chunk boundary only when safely in TEXT state
        if self._state == LexerState.TEXT and self._text_buf:
            self._flush_text(tokens, self._cp_offset)

        if is_eof:
            self._finalize_eof(tokens)

        return tokens

    def _step_char(self, ch: str, cur_cp: int, tokens: list[LexToken]) -> bool:
        st = self._state

        if st == LexerState.TEXT:
            if ch == "<":
                self._flush_text(tokens, cur_cp)
                self._begin_tag(cur_cp)
                self._state = LexerState.TAG_OPEN
                return False
            if ch == "&":
                if not self._text_buf:
                    self._text_start_cp = cur_cp
                self._entity_buf = []
                self._state = LexerState.ENTITY_IN_TEXT
                return False
            if not self._text_buf:
                self._text_start_cp = cur_cp
            self._text_buf.append(ch)
            return False

        if st == LexerState.ENTITY_IN_TEXT:
            if ch == ";":
                entity_name = "".join(self._entity_buf)
                decoded = _ENTITIES.get(entity_name)
                if decoded is not None:
                    self._text_buf.append(decoded)
                else:
                    self._text_buf.append("&" + entity_name + ";")
                self._entity_buf.clear()
                self._state = LexerState.TEXT
                return False
            if ch.isalpha() and len(self._entity_buf) < self._config.max_entity_len:
                self._entity_buf.append(ch)
                return False
            # Not a valid entity; emit literal '&' + buffered chars and reprocess current char
            self._text_buf.append("&" + "".join(self._entity_buf))
            self._entity_buf.clear()
            self._state = LexerState.TEXT
            return True

        # Enforce tag buffer limit for all tag-parsing states
        if len(self._tag_raw) >= self._config.max_tag_buffer_chars:
            raw_str = "".join(self._tag_raw)
            tokens.append(
                LexToken(
                    kind=LexTokenKind.LEX_ERROR,
                    start_cp=self._tag_start_cp,
                    end_cp=cur_cp,
                    raw=raw_str,
                    error_code=LexErrorCode.ERR_LEX_BUFFER_OVERFLOW,
                    error_detail=f"tag buffer exceeded {self._config.max_tag_buffer_chars} chars",
                )
            )
            self._reset_tag_buffers()
            self._state = LexerState.TEXT
            return True

        if st == LexerState.TAG_OPEN:
            if ch == "/":
                self._tag_raw.append(ch)
                self._state = LexerState.CLOSE_TAG_NAME
                return False
            if self._is_name_start(ch):
                self._tag_raw.append(ch)
                self._tag_name_buf.append(ch)
                self._state = LexerState.TAG_NAME
                return False
            # Clinical comparison prose such as "K+ < 3.0" or "SpO2 <= 90%"
            if ch.isspace() or ch.isdigit() or ch in ("=", ">") or ord(ch) > 127:
                self._reset_tag_buffers()
                self._text_start_cp = cur_cp - 1
                self._text_buf.append("<")
                self._state = LexerState.TEXT
                return True
            self._tag_raw.append(ch)
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_INVALID_TAG_NAME,
                f"invalid tag lead character '{ch}'",
            )
            return False

        if st == LexerState.TAG_NAME:
            self._tag_raw.append(ch)
            if self._is_name_char(ch):
                self._tag_name_buf.append(ch)
                return False
            if ch.isspace():
                self._state = LexerState.ATTR_SEEK
                return False
            if ch == ">":
                self._emit_open_tag(tokens, cur_cp + 1)
                return False
            if ch == "/":
                self._state = LexerState.SELF_CLOSE_EXPECT_GT
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_INVALID_TAG_NAME,
                f"invalid character '{ch}' in tag name",
            )
            return False

        if st == LexerState.CLOSE_TAG_NAME:
            self._tag_raw.append(ch)
            if self._is_name_char(ch):
                self._tag_name_buf.append(ch)
                return False
            if ch.isspace() and self._tag_name_buf:
                self._state = LexerState.CLOSE_TAG_WS
                return False
            if ch == ">" and self._tag_name_buf:
                self._emit_close_tag(tokens, cur_cp + 1)
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_INVALID_TAG_NAME,
                f"malformed closing tag near '{ch}'",
            )
            return False

        if st == LexerState.CLOSE_TAG_WS:
            self._tag_raw.append(ch)
            if ch.isspace():
                return False
            if ch == ">":
                self._emit_close_tag(tokens, cur_cp + 1)
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_INVALID_TAG_NAME,
                f"unexpected char '{ch}' in closing tag",
            )
            return False

        if st == LexerState.ATTR_SEEK:
            if ch == "<":
                self._emit_tag_error(
                    tokens,
                    cur_cp,
                    LexErrorCode.ERR_LEX_UNCLOSED_TAG,
                    "encountered '<' before closing previous tag",
                )
                return True
            self._tag_raw.append(ch)
            if ch.isspace():
                return False
            if ch == ">":
                self._emit_open_tag(tokens, cur_cp + 1)
                return False
            if ch == "/":
                self._state = LexerState.SELF_CLOSE_EXPECT_GT
                return False
            if self._is_name_start(ch):
                self._attr_name_buf = [ch]
                self._state = LexerState.ATTR_NAME
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_MALFORMED_ATTR,
                f"unexpected character '{ch}' while seeking attribute",
            )
            return False

        if st == LexerState.ATTR_NAME:
            self._tag_raw.append(ch)
            if self._is_name_char(ch) or ch == ":":
                self._attr_name_buf.append(ch)
                return False
            if ch == "=":
                self._state = LexerState.ATTR_VALUE_START
                return False
            if ch.isspace():
                self._state = LexerState.ATTR_AFTER_NAME
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_MALFORMED_ATTR,
                f"invalid attribute name character '{ch}'",
            )
            return False

        if st == LexerState.ATTR_AFTER_NAME:
            self._tag_raw.append(ch)
            if ch.isspace():
                return False
            if ch == "=":
                self._state = LexerState.ATTR_VALUE_START
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_MALFORMED_ATTR,
                f"expected '=' after attribute name, found '{ch}'",
            )
            return False

        if st == LexerState.ATTR_VALUE_START:
            self._tag_raw.append(ch)
            if ch.isspace():
                return False
            if ch in ('"', "'"):
                self._quote_char = ch
                self._attr_val_buf = []
                self._state = LexerState.ATTR_VALUE_QUOTED
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_UNQUOTED_ATTR,
                f"attribute value must be quoted, got '{ch}'",
            )
            return False

        if st == LexerState.ATTR_VALUE_QUOTED:
            self._tag_raw.append(ch)
            if ch == "\\":
                self._state = LexerState.ATTR_VALUE_ESCAPE
                return False
            if ch == "&":
                self._entity_buf = []
                self._state = LexerState.ENTITY_IN_ATTR
                return False
            if ch == self._quote_char:
                attr_key = "".join(self._attr_name_buf)
                attr_val = "".join(self._attr_val_buf)
                if len(self._attrs) >= self._config.max_attr_count and attr_key not in self._attrs:
                    self._enter_bad_tag(
                        LexErrorCode.ERR_LEX_ATTR_LIMIT,
                        f"attribute count exceeded {self._config.max_attr_count}",
                    )
                    return False
                self._attrs[attr_key] = attr_val
                self._attr_name_buf.clear()
                self._attr_val_buf.clear()
                self._quote_char = ""
                self._state = LexerState.ATTR_SEEK
                return False
            self._attr_val_buf.append(ch)
            return False

        if st == LexerState.ATTR_VALUE_ESCAPE:
            self._tag_raw.append(ch)
            self._attr_val_buf.append(_ESCAPES.get(ch, ch))
            self._state = LexerState.ATTR_VALUE_QUOTED
            return False

        if st == LexerState.ENTITY_IN_ATTR:
            if ch == ";":
                self._tag_raw.append(ch)
                entity_name = "".join(self._entity_buf)
                decoded = _ENTITIES.get(entity_name)
                if decoded is not None:
                    self._attr_val_buf.append(decoded)
                else:
                    self._attr_val_buf.append("&" + entity_name + ";")
                self._entity_buf.clear()
                self._state = LexerState.ATTR_VALUE_QUOTED
                return False
            if ch.isalpha() and len(self._entity_buf) < self._config.max_entity_len:
                self._tag_raw.append(ch)
                self._entity_buf.append(ch)
                return False
            self._attr_val_buf.append("&" + "".join(self._entity_buf))
            self._entity_buf.clear()
            self._state = LexerState.ATTR_VALUE_QUOTED
            return True

        if st == LexerState.SELF_CLOSE_EXPECT_GT:
            self._tag_raw.append(ch)
            if ch == ">":
                self._emit_self_closing_tag(tokens, cur_cp + 1)
                return False
            self._enter_bad_tag(
                LexErrorCode.ERR_LEX_BAD_SELF_CLOSE,
                f"expected '>' after '/', got '{ch}'",
            )
            return False

        if st == LexerState.SKIP_BAD_TAG:
            if ch == ">":
                self._tag_raw.append(ch)
                self._emit_tag_error(
                    tokens,
                    cur_cp + 1,
                    self._bad_tag_code,
                    self._bad_tag_detail,
                )
                return False
            if ch == "<":
                self._emit_tag_error(
                    tokens,
                    cur_cp,
                    self._bad_tag_code,
                    self._bad_tag_detail,
                )
                return True
            self._tag_raw.append(ch)
            return False

        return False

    def _finalize_eof(self, tokens: list[LexToken]) -> None:
        if self._state == LexerState.ENTITY_IN_TEXT:
            self._text_buf.append("&" + "".join(self._entity_buf))
            self._entity_buf.clear()
            self._state = LexerState.TEXT
        if self._state == LexerState.TEXT:
            self._flush_text(tokens, self._cp_offset)
            return
        if self._state == LexerState.TAG_OPEN:
            # Bare trailing '<' treated as truncated literal prose
            self._reset_tag_buffers()
            self._text_start_cp = self._cp_offset - 1
            self._text_buf.append("<")
            self._flush_text(tokens, self._cp_offset)
            self._state = LexerState.TEXT
            return
        code = (
            self._bad_tag_code
            if self._state == LexerState.SKIP_BAD_TAG
            else LexErrorCode.ERR_LEX_TRUNCATED_TAG
        )
        detail = (
            self._bad_tag_detail
            if self._state == LexerState.SKIP_BAD_TAG
            else f"truncated tag in state {self._state.value} at EOF"
        )
        self._emit_tag_error(tokens, self._cp_offset, code, detail)

    def _flush_text(self, tokens: list[LexToken], end_cp: int) -> None:
        if not self._text_buf:
            return
        txt = "".join(self._text_buf)
        tokens.append(
            LexToken(
                kind=LexTokenKind.TEXT,
                start_cp=self._text_start_cp,
                end_cp=end_cp,
                text=txt,
                raw=txt,
            )
        )
        self._text_buf.clear()

    def _begin_tag(self, start_cp: int) -> None:
        self._reset_tag_buffers()
        self._tag_start_cp = start_cp
        self._tag_raw = ["<"]

    def _reset_tag_buffers(self) -> None:
        self._tag_raw.clear()
        self._tag_name_buf.clear()
        self._attrs.clear()
        self._attr_name_buf.clear()
        self._attr_val_buf.clear()
        self._entity_buf.clear()
        self._quote_char = ""
        self._bad_tag_code = LexErrorCode.NONE
        self._bad_tag_detail = ""

    def _enter_bad_tag(self, code: LexErrorCode, detail: str) -> None:
        self._bad_tag_code = code
        self._bad_tag_detail = detail
        self._state = LexerState.SKIP_BAD_TAG

    def _emit_open_tag(self, tokens: list[LexToken], end_cp: int) -> None:
        tokens.append(
            LexToken(
                kind=LexTokenKind.OPEN_TAG,
                start_cp=self._tag_start_cp,
                end_cp=end_cp,
                tag_name="".join(self._tag_name_buf),
                attrs=dict(self._attrs),
                raw="".join(self._tag_raw),
            )
        )
        self._reset_tag_buffers()
        self._state = LexerState.TEXT

    def _emit_self_closing_tag(self, tokens: list[LexToken], end_cp: int) -> None:
        tokens.append(
            LexToken(
                kind=LexTokenKind.SELF_CLOSING_TAG,
                start_cp=self._tag_start_cp,
                end_cp=end_cp,
                tag_name="".join(self._tag_name_buf),
                attrs=dict(self._attrs),
                raw="".join(self._tag_raw),
            )
        )
        self._reset_tag_buffers()
        self._state = LexerState.TEXT

    def _emit_close_tag(self, tokens: list[LexToken], end_cp: int) -> None:
        tokens.append(
            LexToken(
                kind=LexTokenKind.CLOSE_TAG,
                start_cp=self._tag_start_cp,
                end_cp=end_cp,
                tag_name="".join(self._tag_name_buf),
                raw="".join(self._tag_raw),
            )
        )
        self._reset_tag_buffers()
        self._state = LexerState.TEXT

    def _emit_tag_error(
        self,
        tokens: list[LexToken],
        end_cp: int,
        code: LexErrorCode,
        detail: str,
    ) -> None:
        tokens.append(
            LexToken(
                kind=LexTokenKind.LEX_ERROR,
                start_cp=self._tag_start_cp,
                end_cp=end_cp,
                raw="".join(self._tag_raw),
                error_code=code,
                error_detail=detail,
            )
        )
        self._reset_tag_buffers()
        self._state = LexerState.TEXT

    @staticmethod
    def _is_name_start(ch: str) -> bool:
        return ("a" <= ch <= "z") or ("A" <= ch <= "Z") or ch == "_"

    @staticmethod
    def _is_name_char(ch: str) -> bool:
        return (
            ("a" <= ch <= "z")
            or ("A" <= ch <= "Z")
            or ("0" <= ch <= "9")
            or ch in ("_", "-")
        )

    def snapshot(self) -> dict[str, Any]:
        """Serialize every incremental buffer so a mid-tag cut survives a process crash."""
        return {
            "state": self._state.value,
            "cp_offset": self._cp_offset,
            "text_buf": list(self._text_buf),
            "text_start_cp": self._text_start_cp,
            "entity_buf": list(self._entity_buf),
            "tag_raw": list(self._tag_raw),
            "tag_start_cp": self._tag_start_cp,
            "tag_name_buf": list(self._tag_name_buf),
            "attrs": dict(self._attrs),
            "attr_name_buf": list(self._attr_name_buf),
            "attr_val_buf": list(self._attr_val_buf),
            "quote_char": self._quote_char,
            "bad_tag_code": self._bad_tag_code.value,
            "bad_tag_detail": self._bad_tag_detail,
        }

    @classmethod
    def restore(cls, snapshot: dict[str, Any], config: Optional[LexerConfig] = None) -> "IncrementalOrderLexer":
        """Rebuild a lexer from a snapshot produced by :meth:`snapshot`."""
        lexer = cls(config)
        lexer._state = LexerState(str(snapshot["state"]))
        lexer._cp_offset = int(snapshot.get("cp_offset", 0))
        lexer._text_buf = [str(c) for c in snapshot.get("text_buf", ())]
        lexer._text_start_cp = int(snapshot.get("text_start_cp", 0))
        lexer._entity_buf = [str(c) for c in snapshot.get("entity_buf", ())]
        lexer._tag_raw = [str(c) for c in snapshot.get("tag_raw", ())]
        lexer._tag_start_cp = int(snapshot.get("tag_start_cp", 0))
        lexer._tag_name_buf = [str(c) for c in snapshot.get("tag_name_buf", ())]
        lexer._attrs = {str(k): str(v) for k, v in dict(snapshot.get("attrs", {})).items()}
        lexer._attr_name_buf = [str(c) for c in snapshot.get("attr_name_buf", ())]
        lexer._attr_val_buf = [str(c) for c in snapshot.get("attr_val_buf", ())]
        lexer._quote_char = str(snapshot.get("quote_char", ""))
        bad_code = str(snapshot.get("bad_tag_code", ""))
        lexer._bad_tag_code = LexErrorCode(bad_code) if bad_code else LexErrorCode.NONE
        lexer._bad_tag_detail = str(snapshot.get("bad_tag_detail", ""))
        return lexer

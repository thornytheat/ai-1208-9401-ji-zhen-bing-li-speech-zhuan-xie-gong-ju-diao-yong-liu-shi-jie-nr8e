from __future__ import annotations

from typing import Any, Optional

from .contracts import (
    DecodedSpan,
    StitchResult,
    StitcherCursor,
    Utf8ErrorCode,
    Utf8Issue,
)

_REPLACEMENT_CHAR = "\ufffd"


class IncrementalUtf8Stitcher:
    """RFC 3629 byte-by-byte incremental UTF-8 decoder with exact offsets."""

    def __init__(self, strip_leading_bom: bool = True) -> None:
        self._strip_leading_bom = strip_leading_bom
        self._pending = bytearray()
        self._pending_start_byte: int = 0
        self._expected_len: int = 0
        self._byte_offset: int = 0
        self._codepoint_offset: int = 0
        self._bom_checked: bool = False
        self._bom_stripped: bool = False
        self._error_count: int = 0

    def cursor(self) -> StitcherCursor:
        return StitcherCursor(
            total_bytes_consumed=self._byte_offset,
            total_codepoints_emitted=self._codepoint_offset,
            pending_bytes_hex=self._pending.hex(),
            bom_stripped=self._bom_stripped,
            error_count=self._error_count,
        )

    def feed(self, chunk: bytes, is_eof: bool = False) -> StitchResult:
        if not isinstance(chunk, (bytes, bytearray)):
            raise TypeError("chunk must be bytes")
        chars: list[str] = []
        spans: list[DecodedSpan] = []
        issues: list[Utf8Issue] = []
        bom_stripped_here = False

        idx = 0
        length = len(chunk)
        while idx < length:
            byte = chunk[idx]
            cur_byte_pos = self._byte_offset
            self._byte_offset += 1
            idx += 1

            if self._expected_len == 0:
                if byte <= 0x7F:
                    self._bom_checked = True
                    ch = chr(byte)
                    self._append_char(ch, cur_byte_pos, cur_byte_pos + 1, chars, spans)
                    continue

                if 0x80 <= byte <= 0xBF:
                    self._bom_checked = True
                    self._emit_error(
                        Utf8ErrorCode.ERR_UTF8_LONE_CONTINUATION,
                        cur_byte_pos,
                        bytes([byte]),
                        "unexpected UTF-8 continuation byte",
                        chars,
                        spans,
                        issues,
                    )
                    continue

                seq_len = self._lead_byte_length(byte)
                if seq_len == 0:
                    self._bom_checked = True
                    code = (
                        Utf8ErrorCode.ERR_UTF8_OVERLONG
                        if byte in (0xC0, 0xC1)
                        else Utf8ErrorCode.ERR_UTF8_INVALID_LEAD
                    )
                    self._emit_error(
                        code,
                        cur_byte_pos,
                        bytes([byte]),
                        f"invalid UTF-8 lead byte 0x{byte:02x}",
                        chars,
                        spans,
                        issues,
                    )
                    continue

                self._pending.clear()
                self._pending.append(byte)
                self._pending_start_byte = cur_byte_pos
                self._expected_len = seq_len
                continue

            # Currently inside a multi-byte sequence
            if 0x80 <= byte <= 0xBF:
                self._pending.append(byte)
                if not self._validate_prefix():
                    bad = bytes(self._pending[:-1])
                    bad_start = self._pending_start_byte
                    code = self._classify_prefix_error(self._pending)
                    self._pending.clear()
                    self._expected_len = 0
                    self._bom_checked = True
                    self._emit_error(
                        code,
                        bad_start,
                        bad + bytes([byte]),
                        f"invalid UTF-8 continuation sequence 0x{(bad + bytes([byte])).hex()}",
                        chars,
                        spans,
                        issues,
                    )
                    continue

                if len(self._pending) == self._expected_len:
                    cp = self._decode_valid_pending()
                    start_b = self._pending_start_byte
                    end_b = self._byte_offset
                    self._pending.clear()
                    self._expected_len = 0
                    if not self._bom_checked:
                        self._bom_checked = True
                        if self._strip_leading_bom and cp == 0xFEFF and start_b == 0:
                            self._bom_stripped = True
                            bom_stripped_here = True
                            continue
                    self._append_char(chr(cp), start_b, end_b, chars, spans)
            else:
                # Non-continuation byte terminates pending sequence early; reprocess current byte
                truncated = bytes(self._pending)
                trunc_start = self._pending_start_byte
                self._pending.clear()
                self._expected_len = 0
                self._bom_checked = True
                self._emit_error(
                    Utf8ErrorCode.ERR_UTF8_TRUNCATED_SEQ,
                    trunc_start,
                    truncated,
                    f"truncated multi-byte sequence before byte 0x{byte:02x}",
                    chars,
                    spans,
                    issues,
                )
                # Step back to reprocess this byte cleanly as a new sequence start
                idx -= 1
                self._byte_offset -= 1

        if is_eof and self._pending:
            truncated = bytes(self._pending)
            trunc_start = self._pending_start_byte
            self._pending.clear()
            self._expected_len = 0
            self._bom_checked = True
            self._emit_error(
                Utf8ErrorCode.ERR_UTF8_TRUNCATED_EOF,
                trunc_start,
                truncated,
                f"incomplete UTF-8 sequence at EOF ({len(truncated)} trailing bytes)",
                chars,
                spans,
                issues,
            )

        return StitchResult(
            text="".join(chars),
            spans=spans,
            issues=issues,
            bom_stripped=bom_stripped_here,
            cursor=self.cursor(),
        )

    @staticmethod
    def _lead_byte_length(byte: int) -> int:
        if 0xC2 <= byte <= 0xDF:
            return 2
        if 0xE0 <= byte <= 0xEF:
            return 3
        if 0xF0 <= byte <= 0xF4:
            return 4
        return 0

    def _validate_prefix(self) -> bool:
        if len(self._pending) < 2:
            return True
        b0, b1 = self._pending[0], self._pending[1]
        if b0 == 0xE0 and b1 < 0xA0:
            return False
        if b0 == 0xED and b1 >= 0xA0:
            return False
        if b0 == 0xF0 and b1 < 0x90:
            return False
        if b0 == 0xF4 and b1 > 0x8F:
            return False
        return True

    @staticmethod
    def _classify_prefix_error(buf: bytearray) -> Utf8ErrorCode:
        b0, b1 = buf[0], buf[1]
        if b0 == 0xE0 and b1 < 0xA0:
            return Utf8ErrorCode.ERR_UTF8_OVERLONG
        if b0 == 0xED and b1 >= 0xA0:
            return Utf8ErrorCode.ERR_UTF8_SURROGATE
        if b0 == 0xF0 and b1 < 0x90:
            return Utf8ErrorCode.ERR_UTF8_OVERLONG
        if b0 == 0xF4 and b1 > 0x8F:
            return Utf8ErrorCode.ERR_UTF8_OUT_OF_RANGE
        return Utf8ErrorCode.ERR_UTF8_INVALID_LEAD

    def _decode_valid_pending(self) -> int:
        length = len(self._pending)
        if length == 2:
            return ((self._pending[0] & 0x1F) << 6) | (self._pending[1] & 0x3F)
        if length == 3:
            return (
                ((self._pending[0] & 0x0F) << 12)
                | ((self._pending[1] & 0x3F) << 6)
                | (self._pending[2] & 0x3F)
            )
        return (
            ((self._pending[0] & 0x07) << 18)
            | ((self._pending[1] & 0x3F) << 12)
            | ((self._pending[2] & 0x3F) << 6)
            | (self._pending[3] & 0x3F)
        )

    def _append_char(
        self,
        ch: str,
        start_byte: int,
        end_byte: int,
        chars: list[str],
        spans: list[DecodedSpan],
    ) -> None:
        cp_start = self._codepoint_offset
        self._codepoint_offset += 1
        chars.append(ch)
        if spans and spans[-1].end_byte == start_byte and spans[-1].end_codepoint == cp_start:
            prev = spans[-1]
            spans[-1] = DecodedSpan(
                text=prev.text + ch,
                start_byte=prev.start_byte,
                end_byte=end_byte,
                start_codepoint=prev.start_codepoint,
                end_codepoint=self._codepoint_offset,
            )
        else:
            spans.append(
                DecodedSpan(
                    text=ch,
                    start_byte=start_byte,
                    end_byte=end_byte,
                    start_codepoint=cp_start,
                    end_codepoint=self._codepoint_offset,
                )
            )

    def _emit_error(
        self,
        code: Utf8ErrorCode,
        start_byte: int,
        raw: bytes,
        message: str,
        chars: list[str],
        spans: list[DecodedSpan],
        issues: list[Utf8Issue],
    ) -> None:
        self._error_count += 1
        cp_pos = self._codepoint_offset
        issues.append(
            Utf8Issue(
                error_code=code,
                byte_offset=start_byte,
                codepoint_offset=cp_pos,
                raw_hex=raw.hex(),
                message=message,
            )
        )
        self._append_char(_REPLACEMENT_CHAR, start_byte, start_byte + len(raw), chars, spans)

    def reset(self, strip_leading_bom: Optional[bool] = None) -> None:
        if strip_leading_bom is not None:
            self._strip_leading_bom = strip_leading_bom
        self._pending.clear()
        self._pending_start_byte = 0
        self._expected_len = 0
        self._byte_offset = 0
        self._codepoint_offset = 0
        self._bom_checked = False
        self._bom_stripped = False
        self._error_count = 0

    def snapshot(self) -> dict[str, Any]:
        """Serialize the full decoder state so a crashed process can resume mid-sequence."""
        return {
            "strip_leading_bom": self._strip_leading_bom,
            "pending_hex": bytes(self._pending).hex(),
            "pending_start_byte": self._pending_start_byte,
            "expected_len": self._expected_len,
            "byte_offset": self._byte_offset,
            "codepoint_offset": self._codepoint_offset,
            "bom_checked": self._bom_checked,
            "bom_stripped": self._bom_stripped,
            "error_count": self._error_count,
        }

    @classmethod
    def restore(cls, snapshot: dict[str, Any]) -> "IncrementalUtf8Stitcher":
        """Rebuild a decoder from a snapshot produced by :meth:`snapshot`."""
        stitcher = cls(strip_leading_bom=bool(snapshot.get("strip_leading_bom", True)))
        stitcher._pending = bytearray(bytes.fromhex(str(snapshot.get("pending_hex", ""))))
        stitcher._pending_start_byte = int(snapshot.get("pending_start_byte", 0))
        stitcher._expected_len = int(snapshot.get("expected_len", 0))
        stitcher._byte_offset = int(snapshot.get("byte_offset", 0))
        stitcher._codepoint_offset = int(snapshot.get("codepoint_offset", 0))
        stitcher._bom_checked = bool(snapshot.get("bom_checked", False))
        stitcher._bom_stripped = bool(snapshot.get("bom_stripped", False))
        stitcher._error_count = int(snapshot.get("error_count", 0))
        return stitcher

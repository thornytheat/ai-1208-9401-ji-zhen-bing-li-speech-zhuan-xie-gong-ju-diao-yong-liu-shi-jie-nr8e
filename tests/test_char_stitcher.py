from __future__ import annotations

import unittest

from triage_order_stream.char_stitcher import (
    IncrementalUtf8Stitcher,
    Utf8ErrorCode,
)


class TestCharStitcher(unittest.TestCase):
    def test_split_chinese_and_four_byte_emoji_byte_by_byte(self) -> None:
        sample = "急诊抢救室🩺肾上腺素500mcg💉完毕"
        raw = sample.encode("utf-8")
        stitcher = IncrementalUtf8Stitcher()
        parts: list[str] = []
        for idx in range(len(raw)):
            res = stitcher.feed(raw[idx : idx + 1], is_eof=(idx == len(raw) - 1))
            self.assertEqual(res.issues, [])
            parts.append(res.text)
        self.assertEqual("".join(parts), sample)
        cur = stitcher.cursor()
        self.assertEqual(cur.total_bytes_consumed, len(raw))
        self.assertEqual(cur.total_codepoints_emitted, len(sample))
        self.assertEqual(cur.pending_bytes_hex, "")

    def test_leading_bom_stripped_only_at_offset_zero(self) -> None:
        raw = b"\xef\xbb\xbf" + "药名".encode("utf-8") + "\ufeff".encode("utf-8") + "剂量".encode("utf-8")
        stitcher = IncrementalUtf8Stitcher(strip_leading_bom=True)
        out_parts: list[str] = []
        bom_hits = 0
        for idx in range(len(raw)):
            res = stitcher.feed(raw[idx : idx + 1], is_eof=(idx == len(raw) - 1))
            if res.bom_stripped:
                bom_hits += 1
            out_parts.append(res.text)
        self.assertEqual(bom_hits, 1)
        self.assertEqual("".join(out_parts), "药名\ufeff剂量")

    def test_lone_continuation_and_invalid_lead_byte_offsets(self) -> None:
        raw = b"A\x80B\xffC"
        stitcher = IncrementalUtf8Stitcher()
        res = stitcher.feed(raw, is_eof=True)
        self.assertEqual(res.text, "A\ufffdB\ufffdC")
        self.assertEqual(len(res.issues), 2)
        self.assertEqual(res.issues[0].error_code, Utf8ErrorCode.ERR_UTF8_LONE_CONTINUATION)
        self.assertEqual(res.issues[0].byte_offset, 1)
        self.assertEqual(res.issues[0].codepoint_offset, 1)
        self.assertEqual(res.issues[1].error_code, Utf8ErrorCode.ERR_UTF8_INVALID_LEAD)
        self.assertEqual(res.issues[1].byte_offset, 3)
        self.assertEqual(res.issues[1].codepoint_offset, 3)

    def test_overlong_and_surrogate_rejection(self) -> None:
        # 0xE0 0x80 0xAF (overlong '/'), 0xED 0xA0 0x80 (surrogate U+D800)
        raw = b"\xe0\x80\xaf\xed\xa0\x80OK"
        stitcher = IncrementalUtf8Stitcher()
        res = stitcher.feed(raw, is_eof=True)
        codes = [i.error_code for i in res.issues]
        self.assertIn(Utf8ErrorCode.ERR_UTF8_OVERLONG, codes)
        self.assertIn(Utf8ErrorCode.ERR_UTF8_SURROGATE, codes)
        self.assertTrue(res.text.endswith("OK"))

    def test_truncated_multibyte_before_ascii_and_at_eof(self) -> None:
        # Truncated 3-byte Chinese lead before 'X', plus trailing 2 bytes at EOF
        raw = b"\xe8\x82X\xe4\xb8"
        stitcher = IncrementalUtf8Stitcher()
        res = stitcher.feed(raw, is_eof=True)
        self.assertEqual(res.text, "\ufffdX\ufffd")
        codes = [i.error_code for i in res.issues]
        self.assertEqual(
            codes,
            [Utf8ErrorCode.ERR_UTF8_TRUNCATED_SEQ, Utf8ErrorCode.ERR_UTF8_TRUNCATED_EOF],
        )

    def test_out_of_range_four_byte_sequence_rejected(self) -> None:
        # 0xF4 0x90 0x80 0x80 is U+110000 (> U+10FFFF)
        raw = b"\xf4\x90\x80\x80Z"
        stitcher = IncrementalUtf8Stitcher()
        res = stitcher.feed(raw, is_eof=True)
        self.assertTrue(res.text.endswith("Z"))
        self.assertEqual(res.issues[0].error_code, Utf8ErrorCode.ERR_UTF8_OUT_OF_RANGE)


if __name__ == "__main__":
    unittest.main()

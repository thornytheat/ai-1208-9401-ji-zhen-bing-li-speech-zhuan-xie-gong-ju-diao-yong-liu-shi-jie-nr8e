from __future__ import annotations

import unittest

from triage_order_stream.char_stitcher.service import IncrementalUtf8Stitcher
from triage_order_stream.clinical_fsm.service import ClinicalProtocolFsm
from triage_order_stream.order_lexer.service import IncrementalOrderLexer


SAMPLES = [
    (
        "急诊🩺抢救"
        '<clinical_tool name="medication_order" order_id="x1">'
        '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im"}'
        "</clinical_tool>尾"
    ).encode("utf-8"),
    (
        "血钾&lt;3.0 "
        '<clinical_tool name="triage_memo" order_id="z" note="a&amp;b">'
        '{"k":"v"}</clinical_tool>尾部叙事'
    ).encode("utf-8"),
    (
        '<clinical_tool name="medication_order" order_id="y">'
        '<param key="note">半条嵌套'
    ).encode("utf-8"),
    b"\xef\xbb\xbf" + "BOM后急诊给药。".encode("utf-8"),
]


def _run_whole(raw: bytes):
    stitcher = IncrementalUtf8Stitcher()
    lexer = IncrementalOrderLexer()
    fsm = ClinicalProtocolFsm("t", 1)
    step = fsm.consume_tokens(
        lexer.feed(stitcher.feed(raw, is_eof=True).text, is_eof=True),
        is_eof=True,
    )
    return stitcher, lexer, fsm, step


def _run_crash_resume(raw: bytes, cut: int):
    stitcher = IncrementalUtf8Stitcher()
    lexer = IncrementalOrderLexer()
    fsm = ClinicalProtocolFsm("t", 1)
    pre = fsm.consume_tokens(
        lexer.feed(stitcher.feed(raw[:cut], is_eof=False).text, is_eof=False),
        is_eof=False,
    )
    pre_narration = "".join(n.text for n in pre.narrations)
    pre_frames = list(pre.tool_frames)

    # Simulated process crash: rebuild every parser solely from its durable snapshot.
    stitcher = IncrementalUtf8Stitcher.restore(stitcher.snapshot())
    lexer = IncrementalOrderLexer.restore(lexer.snapshot())
    fsm = ClinicalProtocolFsm.restore(fsm.snapshot(), "t")

    post = fsm.consume_tokens(
        lexer.feed(stitcher.feed(raw[cut:], is_eof=True).text, is_eof=True),
        is_eof=True,
    )
    full_narration = pre_narration + "".join(n.text for n in post.narrations)
    full_frames = pre_frames + post.tool_frames
    return stitcher, lexer, fsm, post, full_narration, full_frames


class TestParserSnapshotEquivalence(unittest.TestCase):
    def test_every_byte_cut_recovers_to_exactly_the_whole_packet_outcome(self) -> None:
        for sample in SAMPLES:
            w_stitcher, w_lexer, w_fsm, whole_step = _run_whole(sample)
            whole_narration = "".join(n.text for n in whole_step.narrations)
            whole_frames = [
                (fr.order_id, fr.frame_seq, fr.start_cp, fr.end_cp)
                for fr in whole_step.tool_frames
            ]
            for cut in range(1, len(sample)):
                stitcher, lexer, fsm, post, narration, frames = _run_crash_resume(sample, cut)

                # Verdict content and original-text positions identical to whole packet
                self.assertEqual(narration, whole_narration, (cut, "narration"))
                self.assertEqual(
                    [(fr.order_id, fr.frame_seq, fr.start_cp, fr.end_cp) for fr in frames],
                    whole_frames,
                    (cut, "frames"),
                )
                # Exact byte / codepoint cursors realigned
                self.assertEqual(
                    stitcher.cursor().total_bytes_consumed,
                    w_stitcher.cursor().total_bytes_consumed,
                    (cut, "byte offset"),
                )
                self.assertEqual(
                    stitcher.cursor().total_codepoints_emitted,
                    w_stitcher.cursor().total_codepoints_emitted,
                    (cut, "codepoint offset"),
                )
                self.assertEqual(lexer.codepoint_offset, w_lexer.codepoint_offset, (cut, "lexer cp"))
                self.assertEqual(fsm.state, w_fsm.state, (cut, "fsm state"))
                self.assertEqual(
                    [a.error_code for a in post.anomalies],
                    [a.error_code for a in whole_step.anomalies],
                    (cut, "anomalies"),
                )

    def test_snapshot_restore_roundtrip_is_lossless_for_pending_multibyte_sequence(self) -> None:
        stitcher = IncrementalUtf8Stitcher()
        # Feed exactly the first byte of a 3-byte Chinese character
        stitcher.feed("肾".encode("utf-8")[:1], is_eof=False)
        restored = IncrementalUtf8Stitcher.restore(stitcher.snapshot())
        result = restored.feed("肾".encode("utf-8")[1:], is_eof=True)
        self.assertEqual(result.text, "肾")
        self.assertEqual(result.issues, [])


if __name__ == "__main__":
    unittest.main()

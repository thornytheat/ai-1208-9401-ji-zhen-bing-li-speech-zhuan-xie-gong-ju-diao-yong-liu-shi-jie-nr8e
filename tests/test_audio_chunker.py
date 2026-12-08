from __future__ import annotations

import unittest

from triage_order_stream.audio_chunker import (
    AudioChunkerService,
    ChunkErrorCode,
    ChunkIngressDecision,
    ChunkIntakeConfig,
    SessionStreamState,
)


class TestAudioChunker(unittest.TestCase):
    def test_monotonic_ingest_and_eof_releases_global_budget(self) -> None:
        svc = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=64,
                max_session_bytes=128,
                max_global_bytes=256,
                max_active_sessions=4,
            )
        )
        svc.open_session("s1", "ER-01")
        r0 = svc.ingest_chunk("s1", 0, b"hello-clinical", is_eof=False)
        self.assertEqual(r0.decision, ChunkIngressDecision.ACCEPTED)
        self.assertEqual(r0.expected_next_seq, 1)
        self.assertEqual(svc.global_stats()["global_active_bytes"], len(b"hello-clinical"))

        r1 = svc.ingest_chunk("s1", 1, b"-end", is_eof=True)
        self.assertEqual(r1.decision, ChunkIngressDecision.ACCEPTED)
        self.assertEqual(svc.get_snapshot("s1").state, SessionStreamState.COMPLETED)
        self.assertEqual(svc.global_stats()["global_active_bytes"], 0)

    def test_duplicate_sequence_idempotent_ignore(self) -> None:
        svc = AudioChunkerService()
        svc.open_session("s-dup", "ER-02")
        r0 = svc.ingest_chunk("s-dup", 0, b"chunk0")
        self.assertEqual(r0.decision, ChunkIngressDecision.ACCEPTED)

        dup = svc.ingest_chunk("s-dup", 0, b"chunk0")
        self.assertEqual(dup.decision, ChunkIngressDecision.DUPLICATE_IGNORED)
        self.assertEqual(dup.error_code, ChunkErrorCode.ERR_SEQ_DUPLICATE)
        self.assertEqual(svc.get_snapshot("s-dup").duplicate_chunks, 1)
        self.assertEqual(svc.get_snapshot("s-dup").total_bytes, len(b"chunk0"))

    def test_out_of_order_and_negative_seq_rejected(self) -> None:
        svc = AudioChunkerService()
        svc.open_session("s-ooo", "ER-03")
        r_neg = svc.ingest_chunk("s-ooo", -1, b"abc")
        self.assertEqual(r_neg.decision, ChunkIngressDecision.REJECTED)
        self.assertEqual(r_neg.error_code, ChunkErrorCode.ERR_SEQ_NEGATIVE)

        r_ooo = svc.ingest_chunk("s-ooo", 2, b"abc")
        self.assertEqual(r_ooo.decision, ChunkIngressDecision.REJECTED)
        self.assertEqual(r_ooo.error_code, ChunkErrorCode.ERR_SEQ_OUT_OF_ORDER)
        self.assertEqual(r_ooo.expected_next_seq, 0)

    def test_chunk_and_session_memory_budget_enforcement(self) -> None:
        svc = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=16,
                max_session_bytes=24,
                max_global_bytes=64,
            )
        )
        svc.open_session("s-mem", "ER-04")
        too_big = svc.ingest_chunk("s-mem", 0, b"x" * 17)
        self.assertEqual(too_big.error_code, ChunkErrorCode.ERR_CHUNK_BUDGET)

        ok0 = svc.ingest_chunk("s-mem", 0, b"a" * 16)
        self.assertEqual(ok0.decision, ChunkIngressDecision.ACCEPTED)

        exceed = svc.ingest_chunk("s-mem", 1, b"b" * 10)
        self.assertEqual(exceed.error_code, ChunkErrorCode.ERR_SESSION_BUDGET)
        self.assertEqual(svc.get_snapshot("s-mem").state, SessionStreamState.EXHAUSTED)

    def test_global_budget_and_max_active_sessions_isolation(self) -> None:
        svc = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=32,
                max_session_bytes=64,
                max_global_bytes=64,
                max_active_sessions=2,
            )
        )
        svc.open_session("sA", "ER-A")
        svc.open_session("sB", "ER-B")
        with self.assertRaises(MemoryError):
            svc.open_session("sC", "ER-C")

        self.assertEqual(svc.ingest_chunk("sA", 0, b"1" * 32).decision, ChunkIngressDecision.ACCEPTED)
        self.assertEqual(svc.ingest_chunk("sB", 0, b"2" * 32).decision, ChunkIngressDecision.ACCEPTED)
        over_global = svc.ingest_chunk("sA", 1, b"3" * 8)
        self.assertEqual(over_global.error_code, ChunkErrorCode.ERR_GLOBAL_BUDGET)

    def test_cancel_session_frees_budget_and_blocks_new_chunks(self) -> None:
        svc = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=32,
                max_session_bytes=64,
                max_global_bytes=64,
                max_active_sessions=2,
            )
        )
        svc.open_session("s-cancel", "ER-05")
        svc.ingest_chunk("s-cancel", 0, b"x" * 32)
        snap = svc.cancel_session("s-cancel")
        self.assertEqual(snap.state, SessionStreamState.CANCELLED)
        self.assertEqual(svc.global_stats()["global_active_bytes"], 0)

        after = svc.ingest_chunk("s-cancel", 1, b"y")
        self.assertEqual(after.error_code, ChunkErrorCode.ERR_SESSION_CLOSED)


if __name__ == "__main__":
    unittest.main()

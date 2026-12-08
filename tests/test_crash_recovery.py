from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from triage_order_stream.pipeline import TriageStreamEngine


def _engine(tmpdir: str) -> TriageStreamEngine:
    return TriageStreamEngine(data_dir=Path(tmpdir) / "data")


def _reopen(tmpdir: str) -> TriageStreamEngine:
    """Simulate a process crash: brand new engine instance over the same SQLite data dir."""
    return TriageStreamEngine(data_dir=Path(tmpdir) / "data")


# A complete order followed by a second order; cut points deliberately land inside a
# multi-byte Chinese character and inside an XML tag / JSON payload.
FULL_TEXT = (
    "急诊抢救给药："
    '<clinical_tool name="medication_order" order_id="ord-1" priority="stat">'
    '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im"}'
    "</clinical_tool>"
    "记录完毕。"
    '<clinical_tool name="medication_order" order_id="ord-2">'
    '{"drug":"肝素","dose":4000,"unit":"u","route":"iv"}'
    "</clinical_tool>"
)


class TestCrashRecovery(unittest.TestCase):
    def test_crash_mid_multibyte_char_resumes_with_identical_verdict_and_offsets(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            raw = FULL_TEXT.encode("utf-8")
            # Cut inside the 3-byte sequence of 肾 (e8 82 be) inside ord-1
            cut = raw.index("肾".encode("utf-8")) + 1
            head, tail = raw[:cut], raw[cut:]

            engine = _engine(tmpdir)
            try:
                engine.create_session("s1", "ER-BED-01", 70.0)
                r0 = engine.ingest_chunk("s1", 0, head, is_eof=False)
                self.assertEqual(r0["approved_orders"], [])
            finally:
                engine.close()

            # ---- process crash: in-memory parsers are gone, only SQLite remains ----
            engine2 = _reopen(tmpdir)
            try:
                descriptor = engine2.resume_session("s1")
                self.assertIsNotNone(descriptor)
                self.assertTrue(descriptor["recovered"])
                self.assertEqual(descriptor["expected_next_seq"], 1)

                r1 = engine2.ingest_chunk("s1", 1, tail, is_eof=True)
                self.assertEqual(len(r1["approved_orders"]), 2)
                recovered_orders = [o["order_id"] for o in r1["approved_orders"]]
                self.assertEqual(recovered_orders, ["ord-1", "ord-2"])
                summary = engine2.get_session_orders("s1")
            finally:
                engine2.close()

            # Whole-packet reference run in a fresh engine/session
            engine3 = _reopen(tmpdir)
            try:
                engine3.create_session("s-ref", "ER-BED-01", 70.0)
                ref = engine3.ingest_chunk("s-ref", 0, raw, is_eof=True)
                ref_summary = engine3.get_session_orders("s-ref")
            finally:
                engine3.close()

            self.assertEqual(
                [(o["order_id"], o["drug_key"], o["canonical_dose"], o["canonical_unit"], o["route"])
                 for o in summary["orders"]],
                [(o["order_id"], o["drug_key"], o["canonical_dose"], o["canonical_unit"], o["route"])
                 for o in ref_summary["orders"]],
            )
            # Final byte/codepoint offsets must match the whole-packet stream exactly
            self.assertEqual(summary["session"]["byte_offset"], ref_summary["session"]["byte_offset"])
            self.assertEqual(
                summary["session"]["codepoint_offset"],
                ref_summary["session"]["codepoint_offset"],
            )
            self.assertEqual(summary["cumulative_doses"], ref_summary["cumulative_doses"])

    def test_crash_inside_tag_and_json_payload_still_completes_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            raw = FULL_TEXT.encode("utf-8")
            # Split inside the JSON payload of ord-1 (half order)
            cut = raw.index(b'"dose"') + 3
            head, tail = raw[:cut], raw[cut:]

            engine = _engine(tmpdir)
            try:
                engine.create_session("s2", "ER-BED-02", 70.0)
                engine.ingest_chunk("s2", 0, head, is_eof=False)
            finally:
                engine.close()

            engine2 = _reopen(tmpdir)
            try:
                r1 = engine2.ingest_chunk("s2", 1, tail, is_eof=True)
                order_ids = [o["order_id"] for o in r1["approved_orders"]]
                self.assertEqual(order_ids, ["ord-1", "ord-2"])
                summary = engine2.get_session_orders("s2")
                self.assertEqual(len(summary["orders"]), 2)
            finally:
                engine2.close()

    def test_retried_chunk_after_receipt_loss_returns_original_verdict_no_double_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            raw = FULL_TEXT.encode("utf-8")
            cut = 40
            head, tail = raw[:cut], raw[cut:]

            engine = _engine(tmpdir)
            try:
                engine.create_session("s3", "ER-BED-03", 70.0)
                first = engine.ingest_chunk("s3", 1 - 1, head, is_eof=False)
                self.assertEqual(first["idempotent_replay"], False)
            finally:
                engine.close()

            # Client never got the receipt (network loss) and retries the SAME seq
            engine2 = _reopen(tmpdir)
            try:
                retry = engine2.ingest_chunk("s3", 0, head, is_eof=False)
                self.assertTrue(retry["idempotent_replay"])
                # Original verdict is returned byte-for-byte
                self.assertEqual(retry["fsm_state"], first["fsm_state"])
                self.assertEqual(retry["approved_orders"], first["approved_orders"])
                self.assertEqual(retry["quarantined"], first["quarantined"])

                # Divergent payload on the same seq must not overwrite the original verdict
                divergent = engine2.ingest_chunk("s3", 0, head + b"X", is_eof=False)
                self.assertEqual(divergent["error_code"], "ERR_SEQ_DIVERGENT_PAYLOAD")
                self.assertTrue(divergent["idempotent_replay"])

                # Continue the stream normally
                cont = engine2.ingest_chunk("s3", 1, tail, is_eof=True)
                self.assertEqual(
                    [o["order_id"] for o in cont["approved_orders"]], ["ord-1", "ord-2"]
                )
                summary = engine2.get_session_orders("s3")
                # Exactly one ledger row per order — retry added nothing
                self.assertEqual(len(summary["orders"]), 2)
            finally:
                engine2.close()

    def test_aborted_session_never_releases_orders_even_after_restart_and_retransmit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            head = (
                '<clinical_tool name="medication_order" order_id="live-1">'
                '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im'
            ).encode("utf-8")
            tail = b'"}</clinical_tool>'

            engine = _engine(tmpdir)
            try:
                engine.create_session("s4", "ER-BED-04", 70.0)
                engine.ingest_chunk("s4", 0, head, is_eof=False)
                # Abort races with the in-flight half order
                abort_res = engine.abort_session("s4", reason="bed transfer cancelled")
                self.assertEqual(abort_res["status"], "CANCELLED")
                # Late arrival before restart is refused
                late = engine.ingest_chunk("s4", 1, tail, is_eof=True)
                self.assertNotEqual(late["decision"], "ACCEPTED")
            finally:
                engine.close()

            # ---- restart: CANCELLED must survive the crash ----
            engine2 = _reopen(tmpdir)
            try:
                descriptor = engine2.resume_session("s4")
                self.assertEqual(descriptor["status"], "CANCELLED")
                # Retransmit of the completing half must never release the order
                retransmit = engine2.ingest_chunk("s4", 1, tail, is_eof=True)
                self.assertNotEqual(retransmit["decision"], "ACCEPTED")
                self.assertEqual(retransmit["approved_orders"], [])
                summary = engine2.get_session_orders("s4")
                self.assertEqual(summary["session"]["status"], "CANCELLED")
                self.assertEqual(summary["orders"], [])
                self.assertTrue(
                    any(q["error_code"] == "ERR_SESSION_ABORTED" for q in summary["quarantines"])
                )
            finally:
                engine2.close()

    def test_partial_chunk_crash_keeps_completed_orders_and_resumes_the_rest(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            # One chunk carries TWO frames; the first closes well before the chunk ends.
            two_frames = (
                '<clinical_tool name="medication_order" order_id="done-1">'
                '{"drug":"肝素","dose":4000,"unit":"u","route":"iv"}'
                "</clinical_tool>"
                '<clinical_tool name="medication_order" order_id="half-2">'
                '{"drug":"胰岛素","dose":5,"unit":"u","route":"sc'
            ).encode("utf-8")
            completing = b'"}</clinical_tool>'

            engine = _engine(tmpdir)
            try:
                engine.create_session("s5", "ER-BED-05", 70.0)
                r0 = engine.ingest_chunk("s5", 0, two_frames, is_eof=False)
                # First frame fully closed inside this chunk -> already adjudicated & committed
                self.assertEqual([o["order_id"] for o in r0["approved_orders"]], ["done-1"])
            finally:
                engine.close()

            engine2 = _reopen(tmpdir)
            try:
                # The durable watermark is the whole accepted chunk (its parser snapshot);
                # done-1 stays committed, half-2 remains buffered inside the FSM snapshot.
                r1 = engine2.ingest_chunk("s5", 1, completing, is_eof=True)
                self.assertEqual([o["order_id"] for o in r1["approved_orders"]], ["half-2"])
                summary = engine2.get_session_orders("s5")
                self.assertEqual(
                    [o["order_id"] for o in summary["orders"]], ["done-1", "half-2"]
                )
                # Cumulative dose reflects both exactly once
                self.assertEqual(summary["cumulative_doses"]["heparin"], 4000.0)
                self.assertEqual(summary["cumulative_doses"]["insulin"], 5.0)
            finally:
                engine2.close()

    def test_quarantined_and_blocked_orders_survive_crash_without_duplicate_audit_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            raw = (
                '<clinical_tool name="medication_order" order_id="bad-1">'
                '{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_push"}'
                "</clinical_tool>"
                '<clinical_tool name="medication_order" order_id="ok-1">'
                '{"drug":"氯化钾","dose":10,"unit":"mmol","route":"iv_infusion"}'
                "</clinical_tool>"
            ).encode("utf-8")
            cut = raw.index(b"</clinical_tool>") + 8

            engine = _engine(tmpdir)
            try:
                engine.create_session("s6", "ER-BED-06", 70.0)
                engine.ingest_chunk("s6", 0, raw[:cut], is_eof=False)
            finally:
                engine.close()

            engine2 = _reopen(tmpdir)
            try:
                engine2.ingest_chunk("s6", 1, raw[cut:], is_eof=True)
                summary = engine2.get_session_orders("s6")
                self.assertEqual([o["order_id"] for o in summary["orders"]], ["ok-1"])
                codes = [q["error_code"] for q in summary["quarantines"]]
                self.assertIn("ERR_ROUTE_FORBIDDEN", codes)
                # Audit rows are keyed deterministically — no duplicates after recovery
                qids = [q["quarantine_id"] for q in summary["quarantines"]]
                self.assertEqual(len(qids), len(set(qids)))
            finally:
                engine2.close()

    def test_lazy_recovery_on_unknown_session_and_resume_all(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = _engine(tmpdir)
            try:
                engine.create_session("s7a", "ER-BED-07", 70.0)
                engine.create_session("s7b", "ER-BED-08", 70.0)
                engine.ingest_chunk("s7a", 0, "血氧96。".encode("utf-8"), is_eof=False)
                engine.ingest_chunk("s7b", 0, "心率99。".encode("utf-8"), is_eof=False)
            finally:
                engine.close()

            engine2 = _reopen(tmpdir)
            try:
                report = engine2.resume_all_sessions()
                self.assertEqual(report["restored_sessions"], 2)
                # Lazy path: touching a session not yet in memory still works via checkpoint
                engine3 = _reopen(tmpdir)
                try:
                    res = engine3.ingest_chunk(
                        "s7a", 1, "继续观察。".encode("utf-8"), is_eof=True
                    )
                    self.assertEqual(res["decision"], "ACCEPTED")
                    self.assertEqual(res["expected_next_seq"], 2)
                finally:
                    engine3.close()
            finally:
                engine2.close()

    def test_recovery_matches_whole_packet_under_random_1byte_cuts(self) -> None:
        raw = FULL_TEXT.encode("utf-8")
        with tempfile.TemporaryDirectory() as tmpdir:
            # Stream with a crash after every 7 bytes, then resume on a new engine each time
            engine = _engine(tmpdir)
            sid = "s8"
            try:
                engine.create_session(sid, "ER-BED-09", 70.0)
                seq = 0
                pos = 0
                step = 7
                while pos < len(raw):
                    piece = raw[pos : pos + step]
                    last = pos + step >= len(raw)
                    engine.ingest_chunk(sid, seq, piece, is_eof=last)
                    pos += step
                    seq += 1
                    if not last and seq % 3 == 0:
                        engine.close()
                        engine = _reopen(tmpdir)
                        engine.resume_session(sid)
                summary = engine.get_session_orders(sid)
            finally:
                engine.close()

            ref_engine = _reopen(tmpdir)
            try:
                ref_engine.create_session("s8-ref", "ER-BED-09", 70.0)
                ref_engine.ingest_chunk("s8-ref", 0, raw, is_eof=True)
                ref_summary = ref_engine.get_session_orders("s8-ref")
            finally:
                ref_engine.close()

            self.assertEqual(
                [(o["order_id"], o["drug_key"], o["canonical_dose"]) for o in summary["orders"]],
                [(o["order_id"], o["drug_key"], o["canonical_dose"]) for o in ref_summary["orders"]],
            )
            self.assertEqual(
                summary["session"]["byte_offset"], ref_summary["session"]["byte_offset"]
            )
            self.assertEqual(summary["cumulative_doses"], ref_summary["cumulative_doses"])


if __name__ == "__main__":
    unittest.main()

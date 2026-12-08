from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from triage_order_stream.ward_ledger import (
    DrugSafetyRule,
    FormularyConflictError,
    LedgerErrorCode,
    WardLedgerService,
    build_default_formulary_rules,
)


class TestWardLedger(unittest.TestCase):
    def test_initial_formulary_seeded_and_persisted_in_sqlite_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "ledger.db"
            svc = WardLedgerService(db_path)
            try:
                active = svc.get_active_formulary()
                self.assertEqual(active.version_num, 1)
                self.assertTrue(active.is_active)
                self.assertIsNotNone(active.resolve_drug_rule("肾上腺素"))
                self.assertIsNotNone(active.resolve_drug_rule("kcl"))
            finally:
                svc.close()

            # Reopen and verify persistence
            svc2 = WardLedgerService(db_path)
            try:
                self.assertEqual(svc2.get_active_formulary().version_num, 1)
            finally:
                svc2.close()

    def test_optimistic_lock_publish_and_conflict_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WardLedgerService(Path(tmpdir) / "ledger.db")
            try:
                rules = build_default_formulary_rules()
                rules["epinephrine"] = DrugSafetyRule(
                    drug_key="epinephrine",
                    aliases=("肾上腺素", "adrenaline"),
                    canonical_unit="mg",
                    max_single_dose=0.8,
                    max_cumulative_dose=4.0,
                    max_dose_per_kg=0.015,
                    forbidden_routes=("intrathecal",),
                    allowed_routes=("iv", "im"),
                )
                v2 = svc.publish_formulary_version(1, "er-formulary-2026.2", rules)
                self.assertEqual(v2.version_num, 2)
                self.assertAlmostEqual(v2.rules["epinephrine"].max_single_dose, 0.8)

                # Stale expected_version_num=1 must fail with ERR_VERSION_CONFLICT
                with self.assertRaises(FormularyConflictError) as ctx:
                    svc.publish_formulary_version(1, "stale-update", rules)
                self.assertEqual(ctx.exception.error_code, LedgerErrorCode.ERR_VERSION_CONFLICT)
                self.assertEqual(ctx.exception.current_version, 2)
            finally:
                svc.close()

    def test_formulary_rollback_creates_monotonic_version_and_restores_rules(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WardLedgerService(Path(tmpdir) / "ledger.db")
            try:
                v1 = svc.get_active_formulary()
                rules2 = build_default_formulary_rules()
                rules2["insulin"] = DrugSafetyRule(
                    drug_key="insulin",
                    aliases=("胰岛素",),
                    canonical_unit="u",
                    max_single_dose=10.0,
                    max_cumulative_dose=30.0,
                    max_dose_per_kg=0.2,
                    forbidden_routes=("intrathecal",),
                    allowed_routes=("sc", "iv"),
                )
                v2 = svc.publish_formulary_version(1, "tight-insulin", rules2)
                self.assertEqual(v2.version_num, 2)

                v3 = svc.rollback_formulary_version(expected_version_num=2, target_version_num=1)
                self.assertEqual(v3.version_num, 3)
                self.assertEqual(v3.rolled_back_from, 2)
                self.assertEqual(v3.checksum, v1.checksum)
                self.assertAlmostEqual(v3.rules["insulin"].max_single_dose, 20.0)
            finally:
                svc.close()

    def test_idempotent_order_commit_prevents_cumulative_dose_double_count(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WardLedgerService(Path(tmpdir) / "ledger.db")
            try:
                svc.create_session("s-idem", "ER-01", 70.0, 1)
                first = svc.commit_order(
                    session_id="s-idem",
                    order_id="ord-1",
                    idempotency_key="ord-1:1:0",
                    tool_name="medication_order",
                    formulary_version_num=1,
                    drug_key="epinephrine",
                    canonical_dose=0.5,
                    canonical_unit="mg",
                    route="im",
                    decision="APPROVE_BUFFERED",
                    payload={"drug": "epinephrine", "dose": 0.5},
                )
                self.assertTrue(first.committed)
                self.assertFalse(first.idempotent_replay)

                replay = svc.commit_order(
                    session_id="s-idem",
                    order_id="ord-1",
                    idempotency_key="ord-1:1:0",
                    tool_name="medication_order",
                    formulary_version_num=1,
                    drug_key="epinephrine",
                    canonical_dose=0.5,
                    canonical_unit="mg",
                    route="im",
                    decision="APPROVE_BUFFERED",
                    payload={"drug": "epinephrine", "dose": 0.5},
                )
                self.assertTrue(replay.committed)
                self.assertTrue(replay.idempotent_replay)
                self.assertAlmostEqual(svc.get_cumulative_dose("s-idem", "epinephrine"), 0.5, places=6)
                self.assertEqual(len(svc.list_session_orders("s-idem")), 1)
            finally:
                svc.close()

    def test_stale_formulary_commit_rejected_after_version_bump(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WardLedgerService(Path(tmpdir) / "ledger.db")
            try:
                svc.create_session("s-stale", "ER-02", 70.0, 1)
                svc.publish_formulary_version(1, "v2", build_default_formulary_rules())
                res = svc.commit_order(
                    session_id="s-stale",
                    order_id="ord-old",
                    idempotency_key="ord-old:1:0",
                    tool_name="medication_order",
                    formulary_version_num=1,
                    drug_key="heparin",
                    canonical_dose=5000.0,
                    canonical_unit="u",
                    route="iv",
                    decision="APPROVE_BUFFERED",
                    payload={},
                    strict_version=True,
                )
                self.assertFalse(res.committed)
                self.assertEqual(res.error_code, LedgerErrorCode.ERR_STALE_FORMULARY)
                self.assertEqual(res.active_formulary_version, 2)
            finally:
                svc.close()

    def test_session_checkpoint_and_quarantine_audit_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = WardLedgerService(Path(tmpdir) / "ledger.db")
            try:
                svc.create_session("s-cp", "ER-03", 65.0, 1)
                cp = svc.update_session_checkpoint(
                    "s-cp", "OPEN", last_seq=4, byte_offset=512, codepoint_offset=220, extra_state={"fsm_state": "NARRATION"}
                )
                self.assertEqual(cp.last_seq, 4)
                self.assertEqual(cp.byte_offset, 512)
                svc.record_quarantine(
                    "qr-1", "s-cp", 1, "ERR_ROUTE_FORBIDDEN", "QUARANTINED_DOSE_BLOCKED", "iv_push kcl", "excerpt", 88
                )
                rows = svc.list_session_quarantines("s-cp")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0].error_code, "ERR_ROUTE_FORBIDDEN")
            finally:
                svc.close()


if __name__ == "__main__":
    unittest.main()

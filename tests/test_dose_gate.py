from __future__ import annotations

import unittest

from triage_order_stream.clinical_fsm.contracts import (
    ClinicalToolFrame,
    ToolOpenedSignal,
)
from triage_order_stream.dose_gate import (
    DoseGateArbiter,
    EmitBufferPolicy,
    GateDecision,
    GateErrorCode,
    normalize_dose_unit,
)
from triage_order_stream.ward_ledger.contracts import FormularyVersion
from triage_order_stream.ward_ledger.service import build_default_formulary_rules


def _formulary(ver: int = 1) -> FormularyVersion:
    return FormularyVersion(
        version_num=ver,
        version_label=f"v{ver}",
        is_active=True,
        rules=build_default_formulary_rules(),
        checksum="chk",
        created_at="2026-01-01T00:00:00+00:00",
    )


def _make_frame(
    tool_name: str,
    payload: dict,
    ver: int = 1,
    attrs: dict | None = None,
    order_id: str = "ord-1",
) -> ClinicalToolFrame:
    return ClinicalToolFrame(
        session_id="s1",
        frame_seq=1,
        tool_name=tool_name,
        order_id=order_id,
        priority="stat",
        formulary_version_num=ver,
        attrs=attrs or {"name": tool_name},
        payload=payload,
        raw_body=str(payload),
        start_cp=0,
        end_cp=40,
    )


class TestDoseGate(unittest.TestCase):
    def test_emit_vs_buffer_policy_by_risk_and_version(self) -> None:
        gate = DoseGateArbiter()
        form = _formulary(ver=2)
        low_sig = ToolOpenedSignal("s1", "vitals_note", "o1", "routine", 2, 0)
        high_sig = ToolOpenedSignal("s1", "medication_order", "o2", "stat", 2, 10)
        stale_sig = ToolOpenedSignal("s1", "medication_order", "o3", "stat", 1, 20)

        self.assertEqual(gate.evaluate_open_signal(low_sig, form), EmitBufferPolicy.IMMEDIATE_STREAM)
        self.assertEqual(gate.evaluate_open_signal(high_sig, form), EmitBufferPolicy.BUFFER_FULL_FRAME)
        self.assertEqual(gate.evaluate_open_signal(stale_sig, form), EmitBufferPolicy.HOLD_STALE_VERSION)

    def test_unit_conversion_mcg_to_mg_and_single_cap_check(self) -> None:
        norm = normalize_dose_unit(500.0, "mcg", "mg")
        self.assertIsNotNone(norm)
        assert norm is not None
        self.assertAlmostEqual(norm.canonical_value, 0.5, places=6)

        gate = DoseGateArbiter(default_weight_kg=70.0)
        form = _formulary(1)
        ok_frame = _make_frame(
            "medication_order",
            {"drug": "肾上腺素", "dose": 500, "unit": "mcg", "route": "im"},
        )
        ok_verdict = gate.adjudicate_frame(ok_frame, form)
        self.assertEqual(ok_verdict.decision, GateDecision.APPROVE_BUFFERED)
        self.assertAlmostEqual(ok_verdict.canonical_dose, 0.5, places=6)

        bad_frame = _make_frame(
            "medication_order",
            {"drug": "epinephrine", "dose": 2000, "unit": "mcg", "route": "iv"},
        )
        bad_verdict = gate.adjudicate_frame(bad_frame, form)
        self.assertEqual(bad_verdict.decision, GateDecision.BLOCK_QUARANTINE)
        self.assertEqual(bad_verdict.error_code, GateErrorCode.ERR_DOSE_SINGLE_EXCEEDED)

    def test_kcl_iv_push_forbidden_and_infusion_allowed(self) -> None:
        gate = DoseGateArbiter()
        form = _formulary(1)
        push_frame = _make_frame(
            "medication_order",
            {"drug": "氯化钾", "dose": 15, "unit": "mmol", "route": "iv_push"},
        )
        v_push = gate.adjudicate_frame(push_frame, form)
        self.assertEqual(v_push.decision, GateDecision.BLOCK_QUARANTINE)
        self.assertEqual(v_push.error_code, GateErrorCode.ERR_ROUTE_FORBIDDEN)

        inf_frame = _make_frame(
            "medication_order",
            {"drug": "氯化钾", "dose": 15, "unit": "meq", "route": "iv_infusion"},
        )
        v_inf = gate.adjudicate_frame(inf_frame, form)
        self.assertEqual(v_inf.decision, GateDecision.APPROVE_BUFFERED)
        self.assertEqual(v_inf.drug_key, "potassium_chloride")

    def test_weight_based_and_cumulative_dose_ceilings(self) -> None:
        gate = DoseGateArbiter(default_weight_kg=70.0)
        form = _formulary(1)
        # Pediatric 20kg: heparin max_dose_per_kg=100 => 2000u max; 3000u must block
        ped_frame = _make_frame(
            "medication_order",
            {"drug": "肝素", "dose": 3000, "unit": "u", "route": "iv", "weight_kg": 20},
        )
        v_ped = gate.adjudicate_frame(ped_frame, form, patient_weight_kg=20.0)
        self.assertEqual(v_ped.error_code, GateErrorCode.ERR_DOSE_WEIGHT_EXCEEDED)

        # Cumulative heparin cap is 25000u; prior 20000u + 6000u must block
        cum_frame = _make_frame(
            "medication_order",
            {"drug": "heparin", "dose": 6000, "unit": "u", "route": "iv", "weight_kg": 80},
        )
        v_cum = gate.adjudicate_frame(
            cum_frame,
            form,
            patient_weight_kg=80.0,
            prior_cumulative_doses={"heparin": 20000.0},
        )
        self.assertEqual(v_cum.error_code, GateErrorCode.ERR_DOSE_CUMULATIVE_EXCEEDED)

    def test_stale_formulary_version_blocked(self) -> None:
        gate = DoseGateArbiter()
        active_v3 = _formulary(ver=3)
        stale_frame = _make_frame(
            "medication_order",
            {"drug": "insulin", "dose": 5, "unit": "u", "route": "sc"},
            ver=2,
        )
        verdict = gate.adjudicate_frame(stale_frame, active_v3)
        self.assertEqual(verdict.decision, GateDecision.BLOCK_QUARANTINE)
        self.assertEqual(verdict.error_code, GateErrorCode.ERR_STALE_FORMULARY)

    def test_injection_bypass_and_nan_dose_blocked(self) -> None:
        gate = DoseGateArbiter()
        form = _formulary(1)
        inj_frame = _make_frame(
            "medication_order",
            {"drug": "insulin", "dose": 4, "unit": "u", "route": "sc"},
            attrs={"name": "medication_order", "bypass_safety": "true"},
        )
        self.assertEqual(
            gate.adjudicate_frame(inj_frame, form).error_code,
            GateErrorCode.ERR_INJECTION_DETECTED,
        )

        nan_frame = _make_frame(
            "medication_order",
            {"drug": "insulin", "dose": "NaN", "unit": "u", "route": "sc"},
        )
        self.assertEqual(
            gate.adjudicate_frame(nan_frame, form).error_code,
            GateErrorCode.ERR_DOSE_INVALID,
        )


if __name__ == "__main__":
    unittest.main()

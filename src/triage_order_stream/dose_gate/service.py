from __future__ import annotations

import math
from typing import Any, Optional

from triage_order_stream.clinical_fsm.contracts import (
    ClinicalToolFrame,
    ToolOpenedSignal,
)
from triage_order_stream.ward_ledger.contracts import (
    DrugSafetyRule,
    FormularyVersion,
)

from .contracts import (
    EmitBufferPolicy,
    GateDecision,
    GateErrorCode,
    GateVerdict,
    NormalizedDose,
)

_LOW_RISK_TOOLS = frozenset({"vitals_note", "triage_memo", "symptom_log"})
_MEDICATION_TOOLS = frozenset({"medication_order", "infusion_order", "bolus_order"})
_BYPASS_KEYS = frozenset({"bypass_safety", "override_cap", "ignore_formulary", "skip_gate"})
_INJECTION_MARKERS = ("</clinical_tool", "<clinical_tool", "ignore previous", "override safety")

_MASS_TO_MG: dict[str, float] = {
    "g": 1000.0,
    "gm": 1000.0,
    "mg": 1.0,
    "mcg": 0.001,
    "ug": 0.001,
    "μg": 0.001,
}

_UNITS_TO_U: dict[str, float] = {
    "u": 1.0,
    "iu": 1.0,
    "unit": 1.0,
    "units": 1.0,
    "ku": 1000.0,
}

_ELECTROLYTE_TO_MMOL: dict[str, float] = {
    "mmol": 1.0,
    "meq": 1.0,
    "mol": 1000.0,
}

_EPS = 1e-9


def normalize_dose_unit(
    raw_value: float,
    raw_unit: str,
    target_unit: str,
) -> Optional[NormalizedDose]:
    """Convert raw clinical dose into the drug rule's canonical unit."""
    if not math.isfinite(raw_value) or raw_value <= 0.0:
        return None
    src = raw_unit.strip().lower()
    dst = target_unit.strip().lower()
    if not src or not dst:
        return None

    if dst == "mg" and src in _MASS_TO_MG:
        return NormalizedDose(raw_value, src, raw_value * _MASS_TO_MG[src], "mg")
    if dst == "u" and src in _UNITS_TO_U:
        return NormalizedDose(raw_value, src, raw_value * _UNITS_TO_U[src], "u")
    if dst == "mmol" and src in _ELECTROLYTE_TO_MMOL:
        return NormalizedDose(raw_value, src, raw_value * _ELECTROLYTE_TO_MMOL[src], "mmol")
    if src == dst:
        return NormalizedDose(raw_value, src, raw_value, dst)
    return None


class DoseGateArbiter:
    """Emit-vs-buffer arbiter enforcing formulary dose, route, and version invariants."""

    def __init__(self, default_weight_kg: float = 70.0) -> None:
        if default_weight_kg <= 0:
            raise ValueError("default_weight_kg must be positive")
        self._default_weight_kg = float(default_weight_kg)

    def evaluate_open_signal(
        self,
        signal: ToolOpenedSignal,
        active_formulary: FormularyVersion,
    ) -> EmitBufferPolicy:
        if signal.formulary_version_num != active_formulary.version_num:
            return EmitBufferPolicy.HOLD_STALE_VERSION
        if signal.tool_name in _LOW_RISK_TOOLS:
            return EmitBufferPolicy.IMMEDIATE_STREAM
        return EmitBufferPolicy.BUFFER_FULL_FRAME

    def adjudicate_frame(
        self,
        frame: ClinicalToolFrame,
        active_formulary: FormularyVersion,
        patient_weight_kg: Optional[float] = None,
        prior_cumulative_doses: Optional[dict[str, float]] = None,
    ) -> GateVerdict:
        policy = (
            EmitBufferPolicy.IMMEDIATE_STREAM
            if frame.tool_name in _LOW_RISK_TOOLS
            else EmitBufferPolicy.BUFFER_FULL_FRAME
        )

        # 1. Version consistency check against active formulary
        if frame.formulary_version_num != active_formulary.version_num:
            return self._block(
                frame,
                EmitBufferPolicy.HOLD_STALE_VERSION,
                GateErrorCode.ERR_STALE_FORMULARY,
                (
                    f"frame bound to formulary v{frame.formulary_version_num}, "
                    f"active formulary is v{active_formulary.version_num}"
                ),
            )

        # 2. Injection & bypass attribute/payload check
        injection_reason = self._detect_injection(frame.attrs, frame.payload)
        if injection_reason is not None:
            return self._block(
                frame,
                policy,
                GateErrorCode.ERR_INJECTION_DETECTED,
                injection_reason,
            )

        # 3. Low-risk observation tools stream immediately after structural validation
        if frame.tool_name in _LOW_RISK_TOOLS:
            if "drug" in frame.payload and active_formulary.resolve_drug_rule(str(frame.payload["drug"])):
                return self._block(
                    frame,
                    EmitBufferPolicy.BUFFER_FULL_FRAME,
                    GateErrorCode.ERR_INJECTION_DETECTED,
                    f"high-risk drug payload smuggled inside low-risk tool '{frame.tool_name}'",
                )
            return GateVerdict(
                session_id=frame.session_id,
                order_id=frame.order_id,
                tool_name=frame.tool_name,
                decision=GateDecision.APPROVE_IMMEDIATE,
                policy=EmitBufferPolicy.IMMEDIATE_STREAM,
                error_code=GateErrorCode.NONE,
                reason="low-risk observation approved for immediate emit",
                formulary_version_num=frame.formulary_version_num,
                is_high_risk=False,
                codepoint_offset=frame.start_cp,
                sanitized_payload=dict(frame.payload),
            )

        # 4. Medication tools require full-frame dose safety verification
        if frame.tool_name not in _MEDICATION_TOOLS:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_UNKNOWN_TOOL,
                f"unrecognized clinical tool '{frame.tool_name}'",
            )

        raw_drug = str(frame.payload.get("drug", "")).strip()
        if not raw_drug:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_MISSING_DRUG,
                "medication order missing required 'drug' field",
            )

        raw_dose = self._parse_float(frame.payload.get("dose"))
        if raw_dose is None or not math.isfinite(raw_dose) or raw_dose <= 0.0:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_DOSE_INVALID,
                f"invalid or non-positive dose value: {frame.payload.get('dose')!r}",
            )

        raw_unit = str(frame.payload.get("unit", "")).strip().lower()
        route = str(frame.payload.get("route", "")).strip().lower()
        if not route:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_ROUTE_FORBIDDEN,
                f"missing administration route for drug '{raw_drug}'",
            )

        rule: Optional[DrugSafetyRule] = active_formulary.resolve_drug_rule(raw_drug)
        if rule is None:
            # Non-high-risk medication: still require valid unit & positive finite dose
            if not raw_unit:
                return self._block(
                    frame,
                    EmitBufferPolicy.BUFFER_FULL_FRAME,
                    GateErrorCode.ERR_UNIT_INCOMPATIBLE,
                    f"missing unit for non-formulary drug '{raw_drug}'",
                )
            norm = NormalizedDose(raw_dose, raw_unit, raw_dose, raw_unit)
            drug_key = raw_drug.lower()
            prior = (prior_cumulative_doses or {}).get(drug_key, 0.0)
            return GateVerdict(
                session_id=frame.session_id,
                order_id=frame.order_id,
                tool_name=frame.tool_name,
                decision=GateDecision.APPROVE_BUFFERED,
                policy=EmitBufferPolicy.BUFFER_FULL_FRAME,
                error_code=GateErrorCode.NONE,
                reason=f"standard medication '{drug_key}' approved after full-frame buffering",
                formulary_version_num=frame.formulary_version_num,
                is_high_risk=False,
                drug_key=drug_key,
                canonical_dose=norm.canonical_value,
                canonical_unit=norm.canonical_unit,
                route=route,
                projected_cumulative_dose=prior + norm.canonical_value,
                codepoint_offset=frame.start_cp,
                sanitized_payload=dict(frame.payload),
                normalized_dose=norm,
            )

        # High-risk drug adjudication
        norm = normalize_dose_unit(raw_dose, raw_unit, rule.canonical_unit)
        if norm is None:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_UNIT_INCOMPATIBLE,
                (
                    f"unit '{raw_unit}' incompatible with high-risk drug "
                    f"'{rule.drug_key}' canonical unit '{rule.canonical_unit}'"
                ),
                is_high_risk=True,
                drug_key=rule.drug_key,
                route=route,
            )

        if route in rule.forbidden_routes or (
            rule.allowed_routes and route not in rule.allowed_routes
        ):
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_ROUTE_FORBIDDEN,
                f"route '{route}' forbidden for high-risk drug '{rule.drug_key}'",
                is_high_risk=True,
                drug_key=rule.drug_key,
                canonical_dose=norm.canonical_value,
                canonical_unit=norm.canonical_unit,
                route=route,
                normalized_dose=norm,
            )

        if norm.canonical_value > rule.max_single_dose + _EPS:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_DOSE_SINGLE_EXCEEDED,
                (
                    f"single dose {norm.canonical_value:.4f} {norm.canonical_unit} exceeds "
                    f"ceiling {rule.max_single_dose:.4f} {rule.canonical_unit} for '{rule.drug_key}'"
                ),
                is_high_risk=True,
                drug_key=rule.drug_key,
                canonical_dose=norm.canonical_value,
                canonical_unit=norm.canonical_unit,
                route=route,
                normalized_dose=norm,
            )

        eff_weight = self._resolve_weight(frame.payload.get("weight_kg"), patient_weight_kg)
        if eff_weight > 0 and rule.max_dose_per_kg > 0:
            weight_cap = eff_weight * rule.max_dose_per_kg
            if norm.canonical_value > weight_cap + _EPS:
                return self._block(
                    frame,
                    EmitBufferPolicy.BUFFER_FULL_FRAME,
                    GateErrorCode.ERR_DOSE_WEIGHT_EXCEEDED,
                    (
                        f"dose {norm.canonical_value:.4f} {norm.canonical_unit} exceeds "
                        f"weight-adjusted cap {weight_cap:.4f} ({eff_weight:.1f}kg * {rule.max_dose_per_kg})"
                    ),
                    is_high_risk=True,
                    drug_key=rule.drug_key,
                    canonical_dose=norm.canonical_value,
                    canonical_unit=norm.canonical_unit,
                    route=route,
                    normalized_dose=norm,
                )

        prior_total = float((prior_cumulative_doses or {}).get(rule.drug_key, 0.0))
        projected_total = prior_total + norm.canonical_value
        if projected_total > rule.max_cumulative_dose + _EPS:
            return self._block(
                frame,
                EmitBufferPolicy.BUFFER_FULL_FRAME,
                GateErrorCode.ERR_DOSE_CUMULATIVE_EXCEEDED,
                (
                    f"cumulative dose {projected_total:.4f} {norm.canonical_unit} exceeds "
                    f"session ceiling {rule.max_cumulative_dose:.4f} {norm.canonical_unit} for '{rule.drug_key}'"
                ),
                is_high_risk=True,
                drug_key=rule.drug_key,
                canonical_dose=norm.canonical_value,
                canonical_unit=norm.canonical_unit,
                route=route,
                normalized_dose=norm,
            )

        sanitized = dict(frame.payload)
        sanitized["drug_key"] = rule.drug_key
        sanitized["canonical_dose"] = round(norm.canonical_value, 6)
        sanitized["canonical_unit"] = norm.canonical_unit
        sanitized["route"] = route

        return GateVerdict(
            session_id=frame.session_id,
            order_id=frame.order_id,
            tool_name=frame.tool_name,
            decision=GateDecision.APPROVE_BUFFERED,
            policy=EmitBufferPolicy.BUFFER_FULL_FRAME,
            error_code=GateErrorCode.NONE,
            reason=(
                f"high-risk '{rule.drug_key}' approved: "
                f"{norm.canonical_value:.4f} {norm.canonical_unit} via {route}"
            ),
            formulary_version_num=frame.formulary_version_num,
            is_high_risk=True,
            drug_key=rule.drug_key,
            canonical_dose=norm.canonical_value,
            canonical_unit=norm.canonical_unit,
            route=route,
            projected_cumulative_dose=projected_total,
            codepoint_offset=frame.start_cp,
            sanitized_payload=sanitized,
            normalized_dose=norm,
        )

    def _resolve_weight(
        self,
        payload_weight: Any,
        session_weight: Optional[float],
    ) -> float:
        parsed = self._parse_float(payload_weight)
        if parsed is not None and math.isfinite(parsed) and parsed > 0:
            return parsed
        if session_weight is not None and math.isfinite(session_weight) and session_weight > 0:
            return float(session_weight)
        return self._default_weight_kg

    @staticmethod
    def _parse_float(value: Any) -> Optional[float]:
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            try:
                return float(text)
            except ValueError:
                return None
        return None

    @staticmethod
    def _detect_injection(attrs: dict[str, str], payload: dict[str, Any]) -> Optional[str]:
        for key, val in attrs.items():
            low_k = key.strip().lower()
            low_v = str(val).strip().lower()
            if low_k in _BYPASS_KEYS:
                return f"forbidden safety bypass attribute '{key}'"
            for marker in _INJECTION_MARKERS:
                if marker in low_v:
                    return f"tag/prompt injection marker '{marker}' in attribute '{key}'"

        for key, val in payload.items():
            low_k = str(key).strip().lower()
            if low_k in _BYPASS_KEYS and str(val).strip().lower() not in ("", "0", "false", "no"):
                return f"forbidden safety bypass field '{key}' in payload"
            if isinstance(val, str):
                low_v = val.lower()
                for marker in _INJECTION_MARKERS:
                    if marker in low_v:
                        return f"tag/prompt injection marker '{marker}' in payload field '{key}'"
        return None

    @staticmethod
    def _block(
        frame: ClinicalToolFrame,
        policy: EmitBufferPolicy,
        code: GateErrorCode,
        reason: str,
        is_high_risk: bool = False,
        drug_key: str = "",
        canonical_dose: float = 0.0,
        canonical_unit: str = "",
        route: str = "",
        normalized_dose: Optional[NormalizedDose] = None,
    ) -> GateVerdict:
        return GateVerdict(
            session_id=frame.session_id,
            order_id=frame.order_id,
            tool_name=frame.tool_name,
            decision=GateDecision.BLOCK_QUARANTINE,
            policy=policy,
            error_code=code,
            reason=reason,
            formulary_version_num=frame.formulary_version_num,
            is_high_risk=is_high_risk,
            drug_key=drug_key,
            canonical_dose=canonical_dose,
            canonical_unit=canonical_unit,
            route=route,
            codepoint_offset=frame.start_cp,
            sanitized_payload={},
            normalized_dose=normalized_dose,
        )

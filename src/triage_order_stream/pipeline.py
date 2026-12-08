from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import threading
from typing import Any, Optional

from triage_order_stream.audio_chunker.contracts import (
    ChunkIngressDecision,
    ChunkIntakeConfig,
    SessionStreamState,
)
from triage_order_stream.audio_chunker.service import AudioChunkerService
from triage_order_stream.char_stitcher.service import IncrementalUtf8Stitcher
from triage_order_stream.clinical_fsm.contracts import FsmConfig
from triage_order_stream.clinical_fsm.service import ClinicalProtocolFsm
from triage_order_stream.dose_gate.contracts import EmitBufferPolicy, GateDecision
from triage_order_stream.dose_gate.service import DoseGateArbiter
from triage_order_stream.order_lexer.contracts import LexerConfig
from triage_order_stream.order_lexer.service import IncrementalOrderLexer
from triage_order_stream.quarantine_bay.service import QuarantineBayService
from triage_order_stream.ward_ledger.contracts import DrugSafetyRule, FormularyVersion
from triage_order_stream.ward_ledger.service import (
    WardLedgerService,
    build_default_formulary_rules,
)


def load_profile_config(config_path: Optional[Path | str] = None) -> dict[str, Any]:
    candidates: list[Path] = []
    if config_path is not None:
        candidates.append(Path(config_path))
    env_cfg = os.environ.get("TRIAGE_CONFIG_PATH")
    if env_cfg:
        candidates.append(Path(env_cfg))
    candidates.append(Path(__file__).resolve().parents[2] / "configs" / "profile.json")
    for path in candidates:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    return {}


@dataclass
class _SessionPipeline:
    session_id: str
    ward_bed: str
    patient_weight_kg: float
    bound_formulary_version: int
    stitcher: IncrementalUtf8Stitcher
    lexer: IncrementalOrderLexer
    fsm: ClinicalProtocolFsm
    buffered_open_tools: list[dict[str, Any]]
    cumulative_doses: dict[str, float]
    recovered: bool = False


class TriageStreamEngine:
    """Multi-session coordinator wiring all streaming, safety, quarantine, and ledger modules."""

    def __init__(
        self,
        data_dir: Optional[Path | str] = None,
        config_path: Optional[Path | str] = None,
    ) -> None:
        self._profile = load_profile_config(config_path)
        resolved_dir = Path(
            data_dir
            or os.environ.get("APP_DATA_DIR")
            or "/tmp/triage_order_stream_data"
        )
        resolved_dir.mkdir(parents=True, exist_ok=True)
        self._data_dir = resolved_dir

        chunker_cfg_raw = self._profile.get("chunker", {})
        self._chunker = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=int(chunker_cfg_raw.get("max_chunk_bytes", 16384)),
                max_session_bytes=int(chunker_cfg_raw.get("max_session_bytes", 262144)),
                max_global_bytes=int(chunker_cfg_raw.get("max_global_bytes", 2097152)),
                max_active_sessions=int(chunker_cfg_raw.get("max_active_sessions", 64)),
            )
        )

        lexer_cfg_raw = self._profile.get("lexer", {})
        self._lexer_cfg = LexerConfig(
            max_tag_buffer_chars=int(lexer_cfg_raw.get("max_tag_buffer_chars", 4096)),
            max_attr_count=int(lexer_cfg_raw.get("max_attr_count", 16)),
        )

        fsm_cfg_raw = self._profile.get("fsm", {})
        self._fsm_cfg = FsmConfig(
            max_nesting_depth=int(fsm_cfg_raw.get("max_nesting_depth", 4)),
            max_frame_payload_chars=int(fsm_cfg_raw.get("max_frame_payload_chars", 8192)),
        )

        form_raw = self._profile.get("formulary", {})
        init_rules = self._parse_rules(form_raw.get("high_risk_drugs")) or build_default_formulary_rules()
        init_label = str(form_raw.get("initial_version_label", "er-formulary-2026.1"))

        self._ledger = WardLedgerService(
            self._data_dir / "ward_ledger.db",
            initial_rules=init_rules,
            initial_label=init_label,
        )
        self._gate = DoseGateArbiter(default_weight_kg=70.0)
        self._quarantine = QuarantineBayService()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionPipeline] = {}

    @property
    def ledger(self) -> WardLedgerService:
        return self._ledger

    @property
    def chunker(self) -> AudioChunkerService:
        return self._chunker

    @property
    def quarantine(self) -> QuarantineBayService:
        return self._quarantine

    def close(self) -> None:
        self._ledger.close()

    def get_active_formulary(self) -> FormularyVersion:
        return self._ledger.get_active_formulary()

    def create_session(
        self,
        session_id: str,
        ward_bed: str = "ER-RESUS-01",
        patient_weight_kg: float = 70.0,
    ) -> dict[str, Any]:
        with self._lock:
            active_form = self._ledger.get_active_formulary()
            budget = self._chunker.open_session(session_id, ward_bed=ward_bed)
            cp = self._ledger.create_session(
                session_id=session_id,
                ward_bed=ward_bed,
                patient_weight_kg=patient_weight_kg,
                formulary_version_num=active_form.version_num,
            )
            self._sessions[session_id] = _SessionPipeline(
                session_id=session_id,
                ward_bed=ward_bed,
                patient_weight_kg=float(patient_weight_kg),
                bound_formulary_version=active_form.version_num,
                stitcher=IncrementalUtf8Stitcher(strip_leading_bom=True),
                lexer=IncrementalOrderLexer(self._lexer_cfg),
                fsm=ClinicalProtocolFsm(
                    session_id=session_id,
                    formulary_version_num=active_form.version_num,
                    config=self._fsm_cfg,
                ),
                buffered_open_tools=[],
                cumulative_doses={},
            )
            return {
                "session_id": cp.session_id,
                "ward_bed": cp.ward_bed,
                "patient_weight_kg": cp.patient_weight_kg,
                "formulary_version_num": cp.formulary_version_num,
                "formulary_label": active_form.version_label,
                "status": budget.state.value,
            }

    def resume_session(self, session_id: str) -> Optional[dict[str, Any]]:
        """Rebuild an in-memory session pipeline from durable SQLite state after a crash."""
        with self._lock:
            existing = self._sessions.get(session_id)
            if existing is not None:
                return self._resume_descriptor(existing)

            cp = self._ledger.get_session_checkpoint(session_id)
            if cp is None:
                return None

            state_map = {
                "OPEN": SessionStreamState.OPEN,
                "COMPLETED": SessionStreamState.COMPLETED,
                "CANCELLED": SessionStreamState.CANCELLED,
                "EXHAUSTED": SessionStreamState.EXHAUSTED,
            }
            stream_state = state_map.get(cp.status, SessionStreamState.OPEN)
            accepted_count = self._ledger.count_accepted_chunks(session_id)
            expected_next_seq = cp.last_seq + 1
            self._chunker.restore_session(
                session_id=session_id,
                ward_bed=cp.ward_bed,
                expected_next_seq=expected_next_seq,
                state=stream_state,
                total_bytes=cp.byte_offset,
                accepted_chunks=accepted_count,
            )

            latest = self._ledger.get_latest_chunk_snapshot(session_id)
            if latest is not None and latest["snapshot"]:
                snap = latest["snapshot"]
                stitcher = IncrementalUtf8Stitcher.restore(snap["stitcher"])
                lexer = IncrementalOrderLexer.restore(snap["lexer"], config=self._lexer_cfg)
                fsm = ClinicalProtocolFsm.restore(
                    snap["fsm"],
                    session_id=session_id,
                    config=self._fsm_cfg,
                )
            else:
                stitcher = IncrementalUtf8Stitcher(strip_leading_bom=True)
                lexer = IncrementalOrderLexer(self._lexer_cfg)
                fsm = ClinicalProtocolFsm(
                    session_id=session_id,
                    formulary_version_num=cp.formulary_version_num,
                    config=self._fsm_cfg,
                )

            pipe = _SessionPipeline(
                session_id=session_id,
                ward_bed=cp.ward_bed,
                patient_weight_kg=cp.patient_weight_kg,
                bound_formulary_version=cp.formulary_version_num,
                stitcher=stitcher,
                lexer=lexer,
                fsm=fsm,
                buffered_open_tools=list(cp.extra_state.get("buffered_open_tools", [])),
                cumulative_doses=self._ledger.get_cumulative_dose_map(session_id),
                recovered=True,
            )
            self._sessions[session_id] = pipe

            persisted_quarantines = self._ledger.list_session_quarantines(session_id)
            self._quarantine.prime_session_sequence(
                session_id, len(persisted_quarantines)
            )
            return self._resume_descriptor(pipe)

    def _resume_descriptor(self, pipe: _SessionPipeline) -> dict[str, Any]:
        cp = self._ledger.get_session_checkpoint(pipe.session_id)
        return {
            "session_id": pipe.session_id,
            "recovered": pipe.recovered,
            "status": cp.status if cp else "OPEN",
            "expected_next_seq": (cp.last_seq + 1) if cp else 0,
            "byte_offset": cp.byte_offset if cp else 0,
            "codepoint_offset": cp.codepoint_offset if cp else 0,
            "bound_formulary_version": pipe.bound_formulary_version,
            "fsm_state": pipe.fsm.state.value,
            "buffered_open_tools": len(pipe.buffered_open_tools),
            "cumulative_drugs": len(pipe.cumulative_doses),
        }

    def resume_all_sessions(self) -> dict[str, Any]:
        """Recover every durable session; used at process startup or multi-bed reconnection."""
        with self._lock:
            checkpoints = self._ledger.list_persisted_sessions()
            restored = []
            for cp in checkpoints:
                descriptor = self.resume_session(cp.session_id)
                if descriptor is not None:
                    restored.append(descriptor)
            return {
                "total_sessions": len(checkpoints),
                "restored_sessions": len(restored),
                "sessions": restored,
            }

    def ingest_chunk(
        self,
        session_id: str,
        seq: int,
        payload: bytes,
        is_eof: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            if not isinstance(payload, (bytes, bytearray)):
                raise TypeError("payload must be bytes")
            raw = bytes(payload)
            payload_digest = hashlib.sha256(raw).hexdigest()

            # Durable idempotent fast path: a retried chunk returns the original verdict
            stored = self._ledger.get_chunk_receipt(session_id, seq)
            if stored is not None:
                response = json.loads(json.dumps(stored["response"]))
                response["idempotent_replay"] = True
                if stored["payload_sha256"] != payload_digest:
                    response["decision"] = ChunkIngressDecision.REJECTED.value
                    response["error_code"] = "ERR_SEQ_DIVERGENT_PAYLOAD"
                    response["reason"] = (
                        f"seq {seq} already adjudicated with a different payload; "
                        "original verdict retained, no new ledger entry"
                    )
                return response

            # Lazy crash recovery: unknown in-memory session but durable checkpoint exists
            if self._sessions.get(session_id) is None:
                if self._ledger.get_session_checkpoint(session_id) is not None:
                    self.resume_session(session_id)

            pipe = self._sessions.get(session_id)
            receipt = self._chunker.ingest_chunk(session_id, seq, raw, is_eof=is_eof)
            if receipt.decision != ChunkIngressDecision.ACCEPTED or pipe is None:
                return {
                    "session_id": session_id,
                    "seq": seq,
                    "decision": receipt.decision.value,
                    "error_code": receipt.error_code.value,
                    "reason": receipt.reason,
                    "expected_next_seq": receipt.expected_next_seq,
                    "narrations": [],
                    "buffered_signals": [],
                    "approved_orders": [],
                    "dose_alerts": [],
                    "quarantined": [],
                    "utf8_issues": [],
                    "idempotent_replay": False,
                }

            response = self._process_accepted_chunk(
                pipe=pipe,
                seq=seq,
                payload=raw,
                payload_digest=payload_digest,
                is_eof=is_eof,
                receipt_decision=receipt.decision.value,
                receipt_error=receipt.error_code.value,
                receipt_reason=receipt.reason,
                expected_next_seq=receipt.expected_next_seq,
            )
            return response

    def _process_accepted_chunk(
        self,
        pipe: _SessionPipeline,
        seq: int,
        payload: bytes,
        payload_digest: str,
        is_eof: bool,
        receipt_decision: str,
        receipt_error: str,
        receipt_reason: str,
        expected_next_seq: int,
    ) -> dict[str, Any]:
        session_id = pipe.session_id
        active_form = self._ledger.get_active_formulary()
        stitched = pipe.stitcher.feed(payload, is_eof=is_eof)
        tokens = pipe.lexer.feed(stitched.text, is_eof=is_eof)
        step = pipe.fsm.consume_tokens(tokens, is_eof=is_eof)

        narrations = [
            {"text": n.text, "start_cp": n.start_cp, "end_cp": n.end_cp}
            for n in step.narrations
        ]
        utf8_issues = [
            {
                "error_code": i.error_code.value,
                "byte_offset": i.byte_offset,
                "codepoint_offset": i.codepoint_offset,
                "message": i.message,
            }
            for i in stitched.issues
        ]
        dose_alerts = [
            {
                "drug": a.drug,
                "severity": a.severity,
                "message": a.message,
                "formulary_version_num": a.formulary_version_num,
            }
            for a in step.dose_alerts
        ]

        buffered_signals: list[dict[str, Any]] = []
        for sig in step.opened_signals:
            policy = self._gate.evaluate_open_signal(sig, active_form)
            sig_info = {
                "order_id": sig.order_id,
                "tool_name": sig.tool_name,
                "policy": policy.value,
                "formulary_version_num": sig.formulary_version_num,
            }
            buffered_signals.append(sig_info)
            if policy != EmitBufferPolicy.IMMEDIATE_STREAM:
                pipe.buffered_open_tools.append(sig_info)

        quarantined_out: list[dict[str, Any]] = []
        approved_out: list[dict[str, Any]] = []

        ordered_events: list[tuple[int, int, str, Any]] = []
        for anomaly in step.anomalies:
            ordered_events.append((anomaly.end_cp, anomaly.start_cp, "anomaly", anomaly))
        for frame in step.tool_frames:
            ordered_events.append((frame.end_cp, frame.start_cp, "frame", frame))
        ordered_events.sort(key=lambda item: (item[0], item[1]))

        for _, _, kind, obj in ordered_events:
            if kind == "anomaly":
                rec = self._quarantine.quarantine_fsm_anomaly(obj)
                self._persist_quarantine(rec)
                quarantined_out.append(rec.to_dict())
                continue

            frame = obj
            # Clear matching buffered open signal
            pipe.buffered_open_tools = [
                s for s in pipe.buffered_open_tools if s.get("order_id") != frame.order_id
            ]
            prior_map = self._prior_cumulative_map(pipe, active_form)
            verdict = self._gate.adjudicate_frame(
                frame,
                active_form,
                patient_weight_kg=pipe.patient_weight_kg,
                prior_cumulative_doses=prior_map,
            )
            if verdict.decision == GateDecision.BLOCK_QUARANTINE:
                rec = self._quarantine.quarantine_gate_block(verdict, raw_excerpt=frame.raw_body)
                self._persist_quarantine(rec)
                quarantined_out.append(rec.to_dict())
                continue

            idem_key = f"{frame.order_id}:{frame.frame_seq}:{frame.start_cp}"
            commit_res = self._ledger.commit_order(
                session_id=session_id,
                order_id=frame.order_id,
                idempotency_key=idem_key,
                tool_name=frame.tool_name,
                formulary_version_num=frame.formulary_version_num,
                drug_key=verdict.drug_key,
                canonical_dose=verdict.canonical_dose,
                canonical_unit=verdict.canonical_unit,
                route=verdict.route,
                decision=verdict.decision.value,
                payload=verdict.sanitized_payload,
                strict_version=True,
            )
            if not commit_res.committed:
                rec = self._quarantine.quarantine_rollback_stale(
                    session_id=session_id,
                    bound_version=frame.formulary_version_num,
                    active_version=commit_res.active_formulary_version,
                    order_id=frame.order_id,
                    codepoint_offset=frame.start_cp,
                    excerpt=frame.raw_body,
                )
                self._persist_quarantine(rec)
                quarantined_out.append(rec.to_dict())
                continue

            assert commit_res.record is not None
            if not commit_res.idempotent_replay and verdict.drug_key:
                pipe.cumulative_doses[verdict.drug_key] = (
                    pipe.cumulative_doses.get(verdict.drug_key, 0.0)
                    + float(verdict.canonical_dose)
                )
            approved_out.append(
                {
                    "order_id": commit_res.record.order_id,
                    "tool_name": commit_res.record.tool_name,
                    "drug_key": commit_res.record.drug_key,
                    "canonical_dose": commit_res.record.canonical_dose,
                    "canonical_unit": commit_res.record.canonical_unit,
                    "route": commit_res.record.route,
                    "decision": commit_res.record.decision,
                    "formulary_version_num": commit_res.record.formulary_version_num,
                    "idempotent_replay": commit_res.idempotent_replay,
                }
            )

        cursor = pipe.stitcher.cursor()
        status = "COMPLETED" if is_eof else "OPEN"
        checkpoint = self._ledger.update_session_checkpoint(
            session_id=session_id,
            status=status,
            last_seq=seq,
            byte_offset=cursor.total_bytes_consumed,
            codepoint_offset=cursor.total_codepoints_emitted,
            extra_state={
                "fsm_state": step.state.value,
                "pending_buffered_tools": len(pipe.buffered_open_tools),
                "buffered_open_tools": pipe.buffered_open_tools,
            },
        )

        response = {
            "session_id": session_id,
            "seq": seq,
            "decision": receipt_decision,
            "error_code": receipt_error,
            "reason": receipt_reason,
            "expected_next_seq": expected_next_seq,
            "fsm_state": step.state.value,
            "active_formulary_version": active_form.version_num,
            "bound_formulary_version": pipe.bound_formulary_version,
            "narrations": narrations,
            "buffered_signals": buffered_signals,
            "approved_orders": approved_out,
            "dose_alerts": dose_alerts,
            "quarantined": quarantined_out,
            "utf8_issues": utf8_issues,
            "idempotent_replay": False,
        }

        # Durable per-chunk verdict + exact parser snapshot: the crash recovery watermark.
        parser_snapshot = {
            "stitcher": pipe.stitcher.snapshot(),
            "lexer": pipe.lexer.snapshot(),
            "fsm": pipe.fsm.snapshot(),
            "checkpoint": {
                "last_seq": checkpoint.last_seq,
                "byte_offset": checkpoint.byte_offset,
                "codepoint_offset": checkpoint.codepoint_offset,
            },
        }
        self._ledger.save_chunk_receipt(
            session_id=session_id,
            seq=seq,
            payload_sha256=payload_digest,
            response=response,
            parser_snapshot=parser_snapshot,
            accepted=True,
        )
        return response

    def _prior_cumulative_map(
        self,
        pipe: _SessionPipeline,
        formulary: FormularyVersion,
    ) -> dict[str, float]:
        """In-memory cumulative totals (loaded once at recovery) — no per-frame SQL scan."""
        return {
            drug_key: pipe.cumulative_doses.get(drug_key, 0.0)
            for drug_key in formulary.rules
        }

    def publish_formulary_version(
        self,
        expected_version_num: int,
        version_label: str,
        rules_dict: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        rules = self._parse_rules(rules_dict)
        ver = self._ledger.publish_formulary_version(
            expected_version_num=expected_version_num,
            version_label=version_label,
            rules=rules,
        )
        return self._format_formulary(ver)

    def rollback_formulary_version(
        self,
        expected_version_num: int,
        target_version_num: int,
    ) -> dict[str, Any]:
        with self._lock:
            ver = self._ledger.rollback_formulary_version(
                expected_version_num=expected_version_num,
                target_version_num=target_version_num,
            )
            quarantined_pending = 0
            # Propagate rollback across active sessions with pending unclosed frames
            for sid, pipe in self._sessions.items():
                if pipe.fsm.has_pending_frame and pipe.bound_formulary_version != ver.version_num:
                    anomaly = pipe.fsm.force_resync_narration()
                    excerpt = anomaly.raw_excerpt if anomaly else "in-flight tool frame"
                    cp_off = anomaly.start_cp if anomaly else pipe.lexer.codepoint_offset
                    rec = self._quarantine.quarantine_rollback_stale(
                        session_id=sid,
                        bound_version=pipe.bound_formulary_version,
                        active_version=ver.version_num,
                        order_id="pending-in-flight",
                        codepoint_offset=cp_off,
                        excerpt=excerpt,
                    )
                    self._persist_quarantine(rec)
                    pipe.buffered_open_tools.clear()
                    quarantined_pending += 1
            payload = self._format_formulary(ver)
            payload["quarantined_in_flight_sessions"] = quarantined_pending
            return payload

    def abort_session(self, session_id: str, reason: str = "operator cancelled") -> dict[str, Any]:
        with self._lock:
            if self._sessions.get(session_id) is None:
                # Session may only exist durably (process restarted); recover it first
                if self._ledger.get_session_checkpoint(session_id) is not None:
                    self.resume_session(session_id)
            snap = self._chunker.cancel_session(session_id)
            pipe = self._sessions.get(session_id)
            quarantined_record = None
            if pipe is not None:
                pending_excerpt = ""
                if pipe.fsm.has_pending_frame:
                    anom = pipe.fsm.force_resync_narration()
                    pending_excerpt = anom.raw_excerpt if anom else "pending tool frame"
                rec = self._quarantine.quarantine_aborted_session(
                    session_id=session_id,
                    formulary_version_num=pipe.bound_formulary_version,
                    reason=reason,
                    pending_excerpt=pending_excerpt,
                    codepoint_offset=pipe.lexer.codepoint_offset,
                )
                self._persist_quarantine(rec)
                quarantined_record = rec.to_dict()
                cursor = pipe.stitcher.cursor()
                self._ledger.update_session_checkpoint(
                    session_id=session_id,
                    status="CANCELLED",
                    last_seq=snap.expected_next_seq - 1,
                    byte_offset=cursor.total_bytes_consumed,
                    codepoint_offset=cursor.total_codepoints_emitted,
                    extra_state={
                        "abort_reason": reason,
                        "fsm_state": pipe.fsm.state.value,
                        "buffered_open_tools": [],
                    },
                )
            return {
                "session_id": session_id,
                "status": snap.state.value,
                "quarantined_record": quarantined_record,
            }

    def get_session_orders(self, session_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            cp = self._ledger.get_session_checkpoint(session_id)
            if cp is None:
                return None
            orders = self._ledger.list_session_orders(session_id)
            quarantines = self._ledger.list_session_quarantines(session_id)
            active_form = self._ledger.get_active_formulary()
            cum = self._ledger.get_cumulative_dose_map(session_id)
            return {
                "session": {
                    "session_id": cp.session_id,
                    "ward_bed": cp.ward_bed,
                    "patient_weight_kg": cp.patient_weight_kg,
                    "formulary_version_num": cp.formulary_version_num,
                    "active_formulary_version": active_form.version_num,
                    "status": cp.status,
                    "last_seq": cp.last_seq,
                    "byte_offset": cp.byte_offset,
                    "codepoint_offset": cp.codepoint_offset,
                    "extra_state": cp.extra_state,
                },
                "orders": [
                    {
                        "order_id": o.order_id,
                        "tool_name": o.tool_name,
                        "formulary_version_num": o.formulary_version_num,
                        "drug_key": o.drug_key,
                        "canonical_dose": o.canonical_dose,
                        "canonical_unit": o.canonical_unit,
                        "route": o.route,
                        "decision": o.decision,
                        "payload": json.loads(o.payload_json),
                        "committed_at": o.committed_at,
                    }
                    for o in orders
                ],
                "quarantines": [
                    {
                        "quarantine_id": q.quarantine_id,
                        "formulary_version_num": q.formulary_version_num,
                        "error_code": q.error_code,
                        "disposition": q.disposition,
                        "reason": q.reason,
                        "excerpt": q.excerpt,
                        "codepoint_offset": q.codepoint_offset,
                        "recorded_at": q.recorded_at,
                    }
                    for q in quarantines
                ],
                "cumulative_doses": cum,
            }

    def _persist_quarantine(self, rec: Any) -> None:
        self._ledger.record_quarantine(
            quarantine_id=rec.quarantine_id,
            session_id=rec.session_id,
            formulary_version_num=rec.formulary_version_num,
            error_code=rec.error_code,
            disposition=rec.disposition.value,
            reason=rec.reason,
            excerpt=rec.excerpt,
            codepoint_offset=rec.codepoint_offset,
        )

    @staticmethod
    def _parse_rules(raw: Optional[dict[str, dict[str, Any]]]) -> dict[str, DrugSafetyRule]:
        if not raw:
            return {}
        return {k: DrugSafetyRule.from_dict(k, v) for k, v in raw.items()}

    @staticmethod
    def _format_formulary(ver: FormularyVersion) -> dict[str, Any]:
        return {
            "version_num": ver.version_num,
            "version_label": ver.version_label,
            "is_active": ver.is_active,
            "checksum": ver.checksum,
            "rolled_back_from": ver.rolled_back_from,
            "drug_count": len(ver.rules),
            "drugs": sorted(ver.rules.keys()),
            "created_at": ver.created_at,
        }

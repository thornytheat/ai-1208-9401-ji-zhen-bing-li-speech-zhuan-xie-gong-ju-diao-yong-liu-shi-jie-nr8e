from __future__ import annotations

import hashlib
import re
import threading
from typing import Optional

from triage_order_stream.clinical_fsm.contracts import FsmAnomaly, FsmErrorCode
from triage_order_stream.dose_gate.contracts import GateErrorCode, GateVerdict

from .contracts import (
    QuarantineDisposition,
    QuarantineRecord,
    QuarantineSummary,
    ResyncAction,
)

_MAX_EXCERPT_LEN = 200
_INJECTION_REGEX = re.compile(
    r"(bypass_safety|override_cap|ignore_formulary|ignore\s+previous\s+instructions|"
    r"</clinical_tool\s*>\s*<clinical_tool)",
    re.IGNORECASE,
)


class QuarantineBayService:
    """Local quarantine registry and resynchronization coordinator."""

    def __init__(self, max_records_per_session: int = 512) -> None:
        if max_records_per_session <= 0:
            raise ValueError("max_records_per_session must be positive")
        self._max_records_per_session = max_records_per_session
        self._lock = threading.RLock()
        self._by_session: dict[str, list[QuarantineRecord]] = {}
        self._seq_by_session: dict[str, int] = {}

    def quarantine_fsm_anomaly(self, anomaly: FsmAnomaly) -> QuarantineRecord:
        disposition, action = self._classify_fsm_anomaly(anomaly)
        excerpt = self._sanitize_excerpt(anomaly.raw_excerpt)
        return self._store_record(
            session_id=anomaly.session_id,
            formulary_version_num=anomaly.formulary_version_num,
            error_code=anomaly.error_code.value,
            disposition=disposition,
            resync_action=action,
            reason=anomaly.reason,
            excerpt=excerpt,
            codepoint_offset=anomaly.start_cp,
            order_id="",
        )

    def quarantine_gate_block(
        self,
        verdict: GateVerdict,
        raw_excerpt: str = "",
    ) -> QuarantineRecord:
        disposition = self._classify_gate_error(verdict.error_code)
        action = ResyncAction.CONTINUE_STREAM
        excerpt = self._sanitize_excerpt(raw_excerpt or verdict.reason)
        return self._store_record(
            session_id=verdict.session_id,
            formulary_version_num=verdict.formulary_version_num,
            error_code=verdict.error_code.value,
            disposition=disposition,
            resync_action=action,
            reason=verdict.reason,
            excerpt=excerpt,
            codepoint_offset=verdict.codepoint_offset,
            order_id=verdict.order_id,
        )

    def quarantine_aborted_session(
        self,
        session_id: str,
        formulary_version_num: int,
        reason: str,
        pending_excerpt: str = "",
        codepoint_offset: int = 0,
    ) -> QuarantineRecord:
        return self._store_record(
            session_id=session_id,
            formulary_version_num=formulary_version_num,
            error_code="ERR_SESSION_ABORTED",
            disposition=QuarantineDisposition.QUARANTINED_SESSION_ABORTED,
            resync_action=ResyncAction.CLOSE_SESSION,
            reason=reason,
            excerpt=self._sanitize_excerpt(pending_excerpt or reason),
            codepoint_offset=codepoint_offset,
            order_id="",
        )

    def quarantine_rollback_stale(
        self,
        session_id: str,
        bound_version: int,
        active_version: int,
        order_id: str,
        codepoint_offset: int,
        excerpt: str = "",
    ) -> QuarantineRecord:
        reason = (
            f"formulary version changed from v{bound_version} to v{active_version}; "
            f"order '{order_id}' isolated to prevent stale commit"
        )
        return self._store_record(
            session_id=session_id,
            formulary_version_num=bound_version,
            error_code="ERR_STALE_FORMULARY",
            disposition=QuarantineDisposition.QUARANTINED_STALE_VERSION,
            resync_action=ResyncAction.RESET_TO_NARRATION,
            reason=reason,
            excerpt=self._sanitize_excerpt(excerpt or order_id),
            codepoint_offset=codepoint_offset,
            order_id=order_id,
        )

    @staticmethod
    def inspect_raw_injection(text: str) -> Optional[str]:
        match = _INJECTION_REGEX.search(text)
        if match is None:
            return None
        return f"detected injection signature '{match.group(0)}'"

    def list_records(self, session_id: Optional[str] = None) -> list[QuarantineRecord]:
        with self._lock:
            if session_id is not None:
                return list(self._by_session.get(session_id, ()))
            merged: list[QuarantineRecord] = []
            for sid in sorted(self._by_session):
                merged.extend(self._by_session[sid])
            return merged

    def summarize(self, session_id: Optional[str] = None) -> QuarantineSummary:
        records = self.list_records(session_id)
        by_disp: dict[str, int] = {}
        by_err: dict[str, int] = {}
        resync_resets = 0
        continuations = 0
        aborts = 0
        for rec in records:
            by_disp[rec.disposition.value] = by_disp.get(rec.disposition.value, 0) + 1
            by_err[rec.error_code] = by_err.get(rec.error_code, 0) + 1
            if rec.resync_action == ResyncAction.RESET_TO_NARRATION:
                resync_resets += 1
            elif rec.resync_action == ResyncAction.CONTINUE_STREAM:
                continuations += 1
            elif rec.resync_action == ResyncAction.CLOSE_SESSION:
                aborts += 1
        return QuarantineSummary(
            total_quarantined=len(records),
            by_disposition=by_disp,
            by_error_code=by_err,
            resync_resets=resync_resets,
            stream_continuations=continuations,
            closed_aborts=aborts,
        )

    def clear_session(self, session_id: str) -> None:
        with self._lock:
            self._by_session.pop(session_id, None)
            self._seq_by_session.pop(session_id, None)

    def prime_session_sequence(self, session_id: str, persisted_count: int) -> None:
        """Align the in-memory quarantine counter with durable rows after recovery."""
        with self._lock:
            current = self._seq_by_session.get(session_id, 0)
            if persisted_count > current:
                self._seq_by_session[session_id] = int(persisted_count)

    def _store_record(
        self,
        session_id: str,
        formulary_version_num: int,
        error_code: str,
        disposition: QuarantineDisposition,
        resync_action: ResyncAction,
        reason: str,
        excerpt: str,
        codepoint_offset: int,
        order_id: str,
    ) -> QuarantineRecord:
        with self._lock:
            seq = self._seq_by_session.get(session_id, 0) + 1
            self._seq_by_session[session_id] = seq
            digest_input = (
                f"{session_id}|{seq}|{formulary_version_num}|{error_code}|"
                f"{codepoint_offset}|{order_id}"
            ).encode("utf-8")
            qid = f"qr-{hashlib.sha256(digest_input).hexdigest()[:14]}"
            record = QuarantineRecord(
                quarantine_id=qid,
                session_id=session_id,
                formulary_version_num=int(formulary_version_num),
                error_code=error_code,
                disposition=disposition,
                resync_action=resync_action,
                reason=reason,
                excerpt=excerpt,
                codepoint_offset=int(codepoint_offset),
                order_id=order_id,
            )
            bucket = self._by_session.setdefault(session_id, [])
            if len(bucket) >= self._max_records_per_session:
                bucket.pop(0)
            bucket.append(record)
            return record

    @staticmethod
    def _classify_fsm_anomaly(
        anomaly: FsmAnomaly,
    ) -> tuple[QuarantineDisposition, ResyncAction]:
        code = anomaly.error_code
        if code == FsmErrorCode.ERR_FSM_TRUNCATED_EOF:
            return (
                QuarantineDisposition.QUARANTINED_EOF_TRUNCATED,
                ResyncAction.CLOSE_SESSION,
            )
        if code == FsmErrorCode.ERR_FSM_CLOSED_STREAM:
            return (
                QuarantineDisposition.QUARANTINED_SESSION_ABORTED,
                ResyncAction.CLOSE_SESSION,
            )
        if code in (
            FsmErrorCode.ERR_FSM_NESTING_OVERFLOW,
            FsmErrorCode.ERR_FSM_PAYLOAD_OVERFLOW,
            FsmErrorCode.ERR_FSM_UNCLOSED_TOOL,
            FsmErrorCode.ERR_FSM_MISSING_ATTR,
        ):
            return (
                QuarantineDisposition.QUARANTINED_MALFORMED,
                ResyncAction.RESET_TO_NARRATION,
            )
        if QuarantineBayService.inspect_raw_injection(anomaly.raw_excerpt) is not None:
            return (
                QuarantineDisposition.QUARANTINED_INJECTION,
                ResyncAction.RESET_TO_NARRATION,
            )
        return (
            QuarantineDisposition.QUARANTINED_MALFORMED,
            ResyncAction.CONTINUE_STREAM,
        )

    @staticmethod
    def _classify_gate_error(code: GateErrorCode) -> QuarantineDisposition:
        if code == GateErrorCode.ERR_INJECTION_DETECTED:
            return QuarantineDisposition.QUARANTINED_INJECTION
        if code == GateErrorCode.ERR_STALE_FORMULARY:
            return QuarantineDisposition.QUARANTINED_STALE_VERSION
        return QuarantineDisposition.QUARANTINED_DOSE_BLOCKED

    @staticmethod
    def _sanitize_excerpt(raw: str) -> str:
        compact = " ".join(raw.split())
        if len(compact) <= _MAX_EXCERPT_LEN:
            return compact
        return compact[: _MAX_EXCERPT_LEN - 3] + "..."

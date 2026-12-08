from __future__ import annotations

from dataclasses import dataclass, field
import json
from typing import Any, Optional

from triage_order_stream.order_lexer.contracts import LexToken, LexTokenKind

from .contracts import (
    ClinicalToolFrame,
    DoseAlertFrame,
    FsmAnomaly,
    FsmConfig,
    FsmErrorCode,
    FsmState,
    FsmStepResult,
    NarrationSegment,
    ToolOpenedSignal,
)

_ALLOWED_SUBTAGS = frozenset({"param", "meta", "note"})


@dataclass
class _ActiveFrame:
    tool_name: str
    order_id: str
    priority: str
    attrs: dict[str, str]
    start_cp: int
    formulary_version_num: int
    body_chunks: list[str] = field(default_factory=list)
    body_char_count: int = 0
    nested_params: dict[str, str] = field(default_factory=dict)


@dataclass
class _SubtagNode:
    tag_name: str
    key: str
    chunks: list[str] = field(default_factory=list)


class ClinicalProtocolFsm:
    """Protocol FSM converting incremental LexTokens into typed clinical frames."""

    def __init__(
        self,
        session_id: str,
        formulary_version_num: int,
        config: Optional[FsmConfig] = None,
    ) -> None:
        self._session_id = session_id
        self._formulary_version_num = int(formulary_version_num)
        self._config = config or FsmConfig()
        self._config.validate()
        self._state: FsmState = FsmState.NARRATION
        self._frame_seq: int = 0
        self._active_frame: Optional[_ActiveFrame] = None
        self._subtag_stack: list[_SubtagNode] = []

    @property
    def state(self) -> FsmState:
        return self._state

    @property
    def formulary_version_num(self) -> int:
        return self._formulary_version_num

    @property
    def has_pending_frame(self) -> bool:
        return self._active_frame is not None

    def bind_formulary_version(self, version_num: int) -> None:
        self._formulary_version_num = int(version_num)

    def snapshot(self) -> dict[str, Any]:
        """Serialize FSM state including any half-open tool frame for crash recovery."""
        active: Optional[dict[str, Any]] = None
        if self._active_frame is not None:
            frame = self._active_frame
            active = {
                "tool_name": frame.tool_name,
                "order_id": frame.order_id,
                "priority": frame.priority,
                "attrs": dict(frame.attrs),
                "start_cp": frame.start_cp,
                "formulary_version_num": frame.formulary_version_num,
                "body_chunks": list(frame.body_chunks),
                "body_char_count": frame.body_char_count,
                "nested_params": dict(frame.nested_params),
            }
        return {
            "state": self._state.value,
            "frame_seq": self._frame_seq,
            "formulary_version_num": self._formulary_version_num,
            "active_frame": active,
            "subtag_stack": [
                {"tag_name": node.tag_name, "key": node.key, "chunks": list(node.chunks)}
                for node in self._subtag_stack
            ],
        }

    @classmethod
    def restore(
        cls,
        snapshot: dict[str, Any],
        session_id: str,
        config: Optional[FsmConfig] = None,
    ) -> "ClinicalProtocolFsm":
        """Rebuild an FSM from a snapshot, preserving frame_seq for stable idempotency keys."""
        fsm = cls(
            session_id=session_id,
            formulary_version_num=int(
                snapshot.get("formulary_version_num", 0)
            ),
            config=config,
        )
        fsm._state = FsmState(str(snapshot["state"]))
        fsm._frame_seq = int(snapshot.get("frame_seq", 0))
        active_raw = snapshot.get("active_frame")
        if isinstance(active_raw, dict):
            fsm._active_frame = _ActiveFrame(
                tool_name=str(active_raw["tool_name"]),
                order_id=str(active_raw["order_id"]),
                priority=str(active_raw.get("priority", "routine")),
                attrs={str(k): str(v) for k, v in dict(active_raw.get("attrs", {})).items()},
                start_cp=int(active_raw["start_cp"]),
                formulary_version_num=int(active_raw["formulary_version_num"]),
                body_chunks=[str(c) for c in active_raw.get("body_chunks", ())],
                body_char_count=int(active_raw.get("body_char_count", 0)),
                nested_params={
                    str(k): str(v) for k, v in dict(active_raw.get("nested_params", {})).items()
                },
            )
        fsm._subtag_stack = [
            _SubtagNode(
                tag_name=str(node["tag_name"]),
                key=str(node["key"]),
                chunks=[str(c) for c in node.get("chunks", ())],
            )
            for node in snapshot.get("subtag_stack", ())
        ]
        return fsm

    def force_resync_narration(self) -> Optional[FsmAnomaly]:
        anomaly: Optional[FsmAnomaly] = None
        if self._active_frame is not None:
            raw = "".join(self._active_frame.body_chunks)
            anomaly = FsmAnomaly(
                session_id=self._session_id,
                error_code=FsmErrorCode.ERR_FSM_UNCLOSED_TOOL,
                reason=f"aborted active tool '{self._active_frame.tool_name}' during resync",
                formulary_version_num=self._active_frame.formulary_version_num,
                start_cp=self._active_frame.start_cp,
                end_cp=self._active_frame.start_cp + len(raw),
                raw_excerpt=raw[:160],
                recoverable=True,
            )
        self._active_frame = None
        self._subtag_stack.clear()
        if self._state != FsmState.CLOSED:
            self._state = FsmState.NARRATION
        return anomaly

    def consume_tokens(self, tokens: list[LexToken], is_eof: bool = False) -> FsmStepResult:
        result = FsmStepResult(state=self._state)
        for token in tokens:
            self._process_token(token, result)
        if is_eof:
            self._finalize_eof(result)
        result.state = self._state
        return result

    def _process_token(self, token: LexToken, result: FsmStepResult) -> None:
        if self._state == FsmState.CLOSED:
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_CLOSED_STREAM,
                    reason="received token after stream closed",
                    formulary_version_num=self._formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:120],
                    recoverable=False,
                )
            )
            return

        if token.kind == LexTokenKind.LEX_ERROR:
            self._handle_lex_error(token, result)
            return

        if self._state == FsmState.RESYNC_PENDING:
            self._handle_resync_state(token, result)
            return

        if self._state == FsmState.NARRATION:
            self._handle_narration(token, result)
            return

        if self._state == FsmState.IN_TOOL_BODY:
            self._handle_tool_body(token, result)
            return

        if self._state == FsmState.IN_NESTED_SUBTAG:
            self._handle_nested_subtag(token, result)

    def _handle_lex_error(self, token: LexToken, result: FsmStepResult) -> None:
        if self._active_frame is not None:
            self._active_frame = None
            self._subtag_stack.clear()
            self._state = FsmState.RESYNC_PENDING
        result.anomalies.append(
            FsmAnomaly(
                session_id=self._session_id,
                error_code=FsmErrorCode.ERR_FSM_LEX_FAULT,
                reason=f"lexer error {token.error_code.value}: {token.error_detail}",
                formulary_version_num=self._formulary_version_num,
                start_cp=token.start_cp,
                end_cp=token.end_cp,
                raw_excerpt=token.raw[:160],
                recoverable=True,
            )
        )

    def _handle_resync_state(self, token: LexToken, result: FsmStepResult) -> None:
        if token.kind == LexTokenKind.CLOSE_TAG and token.tag_name == "clinical_tool":
            self._state = FsmState.NARRATION
            return
        if token.kind == LexTokenKind.OPEN_TAG and token.tag_name == "clinical_tool":
            self._state = FsmState.NARRATION
            self._open_clinical_tool(token, result)
            return
        if token.kind == LexTokenKind.SELF_CLOSING_TAG and token.tag_name == "dose_alert":
            self._state = FsmState.NARRATION
            self._emit_dose_alert(token, result)

    def _handle_narration(self, token: LexToken, result: FsmStepResult) -> None:
        if token.kind == LexTokenKind.TEXT:
            if token.text:
                result.narrations.append(
                    NarrationSegment(
                        session_id=self._session_id,
                        text=token.text,
                        start_cp=token.start_cp,
                        end_cp=token.end_cp,
                    )
                )
            return

        if token.kind == LexTokenKind.OPEN_TAG:
            if token.tag_name == "clinical_tool":
                self._open_clinical_tool(token, result)
                return
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_UNKNOWN_TAG,
                    reason=f"unexpected root open tag <{token.tag_name}>",
                    formulary_version_num=self._formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            return

        if token.kind == LexTokenKind.SELF_CLOSING_TAG:
            if token.tag_name == "dose_alert":
                self._emit_dose_alert(token, result)
                return
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_UNKNOWN_TAG,
                    reason=f"unexpected self-closing tag <{token.tag_name}/>",
                    formulary_version_num=self._formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            return

        if token.kind == LexTokenKind.CLOSE_TAG:
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_UNEXPECTED_CLOSE,
                    reason=f"unexpected closing tag </{token.tag_name}> in narration",
                    formulary_version_num=self._formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )

    def _open_clinical_tool(self, token: LexToken, result: FsmStepResult) -> None:
        tool_name = token.attrs.get("name", "").strip()
        if not tool_name:
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_MISSING_ATTR,
                    reason="<clinical_tool> missing required 'name' attribute",
                    formulary_version_num=self._formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            self._state = FsmState.RESYNC_PENDING
            return

        order_id = token.attrs.get("order_id", "").strip()
        if not order_id:
            order_id = f"{self._session_id}-frame-{self._frame_seq + 1}"
        priority = token.attrs.get("priority", "routine").strip().lower() or "routine"

        self._active_frame = _ActiveFrame(
            tool_name=tool_name,
            order_id=order_id,
            priority=priority,
            attrs=dict(token.attrs),
            start_cp=token.start_cp,
            formulary_version_num=self._formulary_version_num,
        )
        self._subtag_stack.clear()
        self._state = FsmState.IN_TOOL_BODY
        result.opened_signals.append(
            ToolOpenedSignal(
                session_id=self._session_id,
                tool_name=tool_name,
                order_id=order_id,
                priority=priority,
                formulary_version_num=self._formulary_version_num,
                start_cp=token.start_cp,
            )
        )

    def _handle_tool_body(self, token: LexToken, result: FsmStepResult) -> None:
        frame = self._active_frame
        assert frame is not None

        if token.kind == LexTokenKind.TEXT:
            if frame.body_char_count + len(token.text) > self._config.max_frame_payload_chars:
                result.anomalies.append(
                    FsmAnomaly(
                        session_id=self._session_id,
                        error_code=FsmErrorCode.ERR_FSM_PAYLOAD_OVERFLOW,
                        reason=f"tool '{frame.tool_name}' payload exceeded {self._config.max_frame_payload_chars} chars",
                        formulary_version_num=frame.formulary_version_num,
                        start_cp=frame.start_cp,
                        end_cp=token.end_cp,
                        raw_excerpt="".join(frame.body_chunks)[:120],
                    )
                )
                self._active_frame = None
                self._subtag_stack.clear()
                self._state = FsmState.RESYNC_PENDING
                return
            frame.body_chunks.append(token.text)
            frame.body_char_count += len(token.text)
            return

        if token.kind == LexTokenKind.OPEN_TAG:
            if token.tag_name == "clinical_tool":
                # Previous tool tag was never closed; quarantine old frame and start new one cleanly
                result.anomalies.append(
                    FsmAnomaly(
                        session_id=self._session_id,
                        error_code=FsmErrorCode.ERR_FSM_UNCLOSED_TOOL,
                        reason=f"previous <clinical_tool name='{frame.tool_name}'> unclosed before next tool",
                        formulary_version_num=frame.formulary_version_num,
                        start_cp=frame.start_cp,
                        end_cp=token.start_cp,
                        raw_excerpt="".join(frame.body_chunks)[:160],
                    )
                )
                self._active_frame = None
                self._subtag_stack.clear()
                self._state = FsmState.NARRATION
                self._open_clinical_tool(token, result)
                return

            if token.tag_name in _ALLOWED_SUBTAGS:
                if 1 + len(self._subtag_stack) + 1 > self._config.max_nesting_depth:
                    self._abort_nesting(frame, token, result)
                    return
                key = token.attrs.get("key", token.tag_name).strip() or token.tag_name
                self._subtag_stack.append(_SubtagNode(tag_name=token.tag_name, key=key))
                self._state = FsmState.IN_NESTED_SUBTAG
                return

            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_UNKNOWN_TAG,
                    reason=f"disallowed nested tag <{token.tag_name}> inside <clinical_tool>",
                    formulary_version_num=frame.formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            return

        if token.kind == LexTokenKind.SELF_CLOSING_TAG:
            if token.tag_name == "dose_alert":
                self._emit_dose_alert(token, result)
                return
            if token.tag_name == "param":
                k = token.attrs.get("key", "").strip()
                if k:
                    frame.nested_params[k] = token.attrs.get("value", "")
                return
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_UNKNOWN_TAG,
                    reason=f"unknown self-closing tag <{token.tag_name}/> inside tool",
                    formulary_version_num=frame.formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            return

        if token.kind == LexTokenKind.CLOSE_TAG:
            if token.tag_name == "clinical_tool":
                self._complete_tool_frame(frame, token.end_cp, result)
                return
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_MISMATCHED_CLOSE,
                    reason=f"expected </clinical_tool>, got </{token.tag_name}>",
                    formulary_version_num=frame.formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )

    def _handle_nested_subtag(self, token: LexToken, result: FsmStepResult) -> None:
        frame = self._active_frame
        assert frame is not None and self._subtag_stack

        if token.kind == LexTokenKind.TEXT:
            if frame.body_char_count + len(token.text) > self._config.max_frame_payload_chars:
                result.anomalies.append(
                    FsmAnomaly(
                        session_id=self._session_id,
                        error_code=FsmErrorCode.ERR_FSM_PAYLOAD_OVERFLOW,
                        reason="nested subtag payload exceeded max_frame_payload_chars",
                        formulary_version_num=frame.formulary_version_num,
                        start_cp=frame.start_cp,
                        end_cp=token.end_cp,
                        raw_excerpt=token.text[:120],
                    )
                )
                self._active_frame = None
                self._subtag_stack.clear()
                self._state = FsmState.RESYNC_PENDING
                return
            self._subtag_stack[-1].chunks.append(token.text)
            frame.body_char_count += len(token.text)
            return

        if token.kind == LexTokenKind.OPEN_TAG:
            if token.tag_name in _ALLOWED_SUBTAGS:
                if 1 + len(self._subtag_stack) + 1 > self._config.max_nesting_depth:
                    self._abort_nesting(frame, token, result)
                    return
                key = token.attrs.get("key", token.tag_name).strip() or token.tag_name
                self._subtag_stack.append(_SubtagNode(tag_name=token.tag_name, key=key))
                return
            self._abort_nesting(frame, token, result)
            return

        if token.kind == LexTokenKind.CLOSE_TAG:
            top = self._subtag_stack[-1]
            if token.tag_name == top.tag_name:
                self._subtag_stack.pop()
                val = "".join(top.chunks).strip()
                if self._subtag_stack:
                    self._subtag_stack[-1].chunks.append(f"{top.key}={val}")
                else:
                    frame.nested_params[top.key] = val
                    self._state = FsmState.IN_TOOL_BODY
                return

            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_MISMATCHED_CLOSE,
                    reason=f"expected </{top.tag_name}>, got </{token.tag_name}>",
                    formulary_version_num=frame.formulary_version_num,
                    start_cp=token.start_cp,
                    end_cp=token.end_cp,
                    raw_excerpt=token.raw[:160],
                )
            )
            if token.tag_name == "clinical_tool":
                self._active_frame = None
                self._subtag_stack.clear()
                self._state = FsmState.NARRATION

    def _abort_nesting(
        self,
        frame: _ActiveFrame,
        token: LexToken,
        result: FsmStepResult,
    ) -> None:
        result.anomalies.append(
            FsmAnomaly(
                session_id=self._session_id,
                error_code=FsmErrorCode.ERR_FSM_NESTING_OVERFLOW,
                reason=(
                    f"nesting depth exceeded limit {self._config.max_nesting_depth} "
                    f"at <{token.tag_name}>"
                ),
                formulary_version_num=frame.formulary_version_num,
                start_cp=frame.start_cp,
                end_cp=token.end_cp,
                raw_excerpt=token.raw[:160],
            )
        )
        self._active_frame = None
        self._subtag_stack.clear()
        self._state = FsmState.RESYNC_PENDING

    def _complete_tool_frame(
        self,
        frame: _ActiveFrame,
        end_cp: int,
        result: FsmStepResult,
    ) -> None:
        raw_body = "".join(frame.body_chunks).strip()
        self._active_frame = None
        self._subtag_stack.clear()
        self._state = FsmState.NARRATION

        payload, parse_err = self._parse_payload(raw_body, frame.nested_params)
        if parse_err is not None:
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_MALFORMED_BODY,
                    reason=parse_err,
                    formulary_version_num=frame.formulary_version_num,
                    start_cp=frame.start_cp,
                    end_cp=end_cp,
                    raw_excerpt=raw_body[:160],
                )
            )
            return

        self._frame_seq += 1
        result.tool_frames.append(
            ClinicalToolFrame(
                session_id=self._session_id,
                frame_seq=self._frame_seq,
                tool_name=frame.tool_name,
                order_id=frame.order_id,
                priority=frame.priority,
                formulary_version_num=frame.formulary_version_num,
                attrs=frame.attrs,
                payload=payload,
                raw_body=raw_body,
                start_cp=frame.start_cp,
                end_cp=end_cp,
            )
        )

    def _emit_dose_alert(self, token: LexToken, result: FsmStepResult) -> None:
        drug = token.attrs.get("drug", "").strip()
        severity = token.attrs.get("severity", "info").strip().lower() or "info"
        message = token.attrs.get("message", "").strip()
        result.dose_alerts.append(
            DoseAlertFrame(
                session_id=self._session_id,
                drug=drug,
                severity=severity,
                message=message,
                formulary_version_num=self._formulary_version_num,
                attrs=dict(token.attrs),
                start_cp=token.start_cp,
                end_cp=token.end_cp,
            )
        )

    def _finalize_eof(self, result: FsmStepResult) -> None:
        if self._active_frame is not None:
            raw = "".join(self._active_frame.body_chunks)
            result.anomalies.append(
                FsmAnomaly(
                    session_id=self._session_id,
                    error_code=FsmErrorCode.ERR_FSM_TRUNCATED_EOF,
                    reason=(
                        f"truncated <clinical_tool name='{self._active_frame.tool_name}'> "
                        f"unclosed at EOF"
                    ),
                    formulary_version_num=self._active_frame.formulary_version_num,
                    start_cp=self._active_frame.start_cp,
                    end_cp=self._active_frame.start_cp + len(raw),
                    raw_excerpt=raw[:160],
                    recoverable=False,
                )
            )
            self._active_frame = None
            self._subtag_stack.clear()
        self._state = FsmState.CLOSED

    @staticmethod
    def _parse_payload(
        raw_body: str,
        nested_params: dict[str, str],
    ) -> tuple[dict[str, Any], Optional[str]]:
        merged: dict[str, Any] = {}
        if raw_body:
            if raw_body.startswith("{"):
                try:
                    parsed = json.loads(raw_body)
                except json.JSONDecodeError as exc:
                    return {}, f"invalid JSON tool payload: {exc.msg}"
                if not isinstance(parsed, dict):
                    return {}, "tool JSON payload must be an object"
                merged.update(parsed)
            else:
                for item in raw_body.split(";"):
                    piece = item.strip()
                    if not piece:
                        continue
                    if "=" not in piece:
                        return {}, f"malformed key=value segment '{piece[:40]}'"
                    k, v = piece.split("=", 1)
                    merged[k.strip()] = v.strip()
        for k, v in nested_params.items():
            merged[k] = v
        return merged, None

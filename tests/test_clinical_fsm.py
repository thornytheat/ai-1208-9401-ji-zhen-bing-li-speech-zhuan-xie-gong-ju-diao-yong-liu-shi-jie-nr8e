from __future__ import annotations

import unittest

from triage_order_stream.clinical_fsm import (
    ClinicalProtocolFsm,
    FsmConfig,
    FsmErrorCode,
    FsmState,
)
from triage_order_stream.order_lexer import IncrementalOrderLexer


class TestClinicalFsm(unittest.TestCase):
    def _run_stream(
        self,
        text: str,
        formulary_version: int = 3,
        config: FsmConfig | None = None,
    ):
        lex = IncrementalOrderLexer()
        fsm = ClinicalProtocolFsm("fsm-s1", formulary_version, config=config)
        toks = lex.feed(text, is_eof=True)
        return fsm, fsm.consume_tokens(toks, is_eof=True)

    def test_narration_tool_frame_and_version_binding(self) -> None:
        src = (
            '抢救开始。'
            '<clinical_tool name="medication_order" order_id="o1" priority="stat">'
            '{"drug":"epinephrine","dose":0.5,"unit":"mg","route":"im"}'
            '</clinical_tool>'
            '<dose_alert drug="epinephrine" severity="info" message="ok" />'
        )
        fsm, res = self._run_stream(src, formulary_version=7)
        self.assertEqual(fsm.state, FsmState.CLOSED)
        self.assertEqual(res.anomalies, [])
        self.assertEqual(len(res.tool_frames), 1)
        frame = res.tool_frames[0]
        self.assertEqual(frame.formulary_version_num, 7)
        self.assertEqual(frame.order_id, "o1")
        self.assertEqual(frame.payload["drug"], "epinephrine")
        self.assertEqual(len(res.dose_alerts), 1)
        self.assertEqual(res.dose_alerts[0].formulary_version_num, 7)

    def test_nested_param_subtags_merged_into_payload(self) -> None:
        src = (
            '<clinical_tool name="medication_order" order_id="o-nest">'
            '<param key="drug">heparin</param>'
            '<param key="dose">5000</param>'
            '<param key="unit" value="u" />'
            '<param key="route">iv</param>'
            '</clinical_tool>'
        )
        _, res = self._run_stream(src)
        self.assertEqual(res.anomalies, [])
        self.assertEqual(len(res.tool_frames), 1)
        self.assertEqual(res.tool_frames[0].payload["drug"], "heparin")
        self.assertEqual(res.tool_frames[0].payload["unit"], "u")

    def test_max_nesting_depth_overflow_resyncs_cleanly(self) -> None:
        src = (
            '<clinical_tool name="vitals_note" order_id="bad-nest">'
            '<param key="a"><param key="b"><param key="c">deep</param></param></param>'
            '</clinical_tool>'
            '<clinical_tool name="vitals_note" order_id="good-after">{"hr":90}</clinical_tool>'
        )
        _, res = self._run_stream(src, config=FsmConfig(max_nesting_depth=3))
        self.assertEqual(len(res.anomalies), 1)
        self.assertEqual(res.anomalies[0].error_code, FsmErrorCode.ERR_FSM_NESTING_OVERFLOW)
        self.assertEqual(len(res.tool_frames), 1)
        self.assertEqual(res.tool_frames[0].order_id, "good-after")

    def test_unclosed_tool_recovers_when_next_tool_starts(self) -> None:
        src = (
            '<clinical_tool name="medication_order" order_id="broken">{"drug":"kcl"'
            '<clinical_tool name="vitals_note" order_id="recovered">{"spo2":97}</clinical_tool>'
        )
        _, res = self._run_stream(src)
        self.assertEqual(res.anomalies[0].error_code, FsmErrorCode.ERR_FSM_UNCLOSED_TOOL)
        self.assertEqual(len(res.tool_frames), 1)
        self.assertEqual(res.tool_frames[0].order_id, "recovered")

    def test_truncated_eof_tool_produces_anomaly_and_no_frame(self) -> None:
        src = '<clinical_tool name="medication_order" order_id="eof-cut">{"drug":"insulin","dose":10'
        _, res = self._run_stream(src)
        self.assertEqual(res.tool_frames, [])
        self.assertEqual(len(res.anomalies), 1)
        self.assertEqual(res.anomalies[0].error_code, FsmErrorCode.ERR_FSM_TRUNCATED_EOF)

    def test_payload_overflow_and_invalid_json_body(self) -> None:
        big_src = (
            '<clinical_tool name="triage_memo" order_id="big">'
            + ("x" * 120)
            + '</clinical_tool>'
            '<clinical_tool name="vitals_note" order_id="badjson">{not valid json}</clinical_tool>'
        )
        _, res = self._run_stream(big_src, config=FsmConfig(max_frame_payload_chars=80))
        codes = [a.error_code for a in res.anomalies]
        self.assertIn(FsmErrorCode.ERR_FSM_PAYLOAD_OVERFLOW, codes)
        self.assertIn(FsmErrorCode.ERR_FSM_MALFORMED_BODY, codes)
        self.assertEqual(res.tool_frames, [])


if __name__ == "__main__":
    unittest.main()

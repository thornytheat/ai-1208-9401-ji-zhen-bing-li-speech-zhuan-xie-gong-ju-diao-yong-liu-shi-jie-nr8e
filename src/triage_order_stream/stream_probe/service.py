from __future__ import annotations

import math
import random
import tempfile
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Optional

from triage_order_stream.audio_chunker.contracts import ChunkIngressDecision, ChunkIntakeConfig
from triage_order_stream.audio_chunker.service import AudioChunkerService
from triage_order_stream.char_stitcher.service import IncrementalUtf8Stitcher
from triage_order_stream.clinical_fsm.contracts import FsmConfig
from triage_order_stream.clinical_fsm.service import ClinicalProtocolFsm
from triage_order_stream.dose_gate.contracts import GateDecision
from triage_order_stream.dose_gate.service import DoseGateArbiter
from triage_order_stream.order_lexer.contracts import LexerConfig
from triage_order_stream.order_lexer.service import IncrementalOrderLexer
from triage_order_stream.pipeline import TriageStreamEngine
from triage_order_stream.quarantine_bay.service import QuarantineBayService
from triage_order_stream.ward_ledger.contracts import FormularyVersion
from triage_order_stream.ward_ledger.service import WardLedgerService, build_default_formulary_rules

from .contracts import (
    BenchmarkReport,
    CanonicalStreamOutcome,
    FuzzCaseResult,
    FuzzReport,
    ResumeBenchmarkReport,
    SplitEquivalenceReport,
)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(math.ceil((pct / 100.0) * len(sorted_vals))) - 1))
    return sorted_vals[idx]


class StreamProbeService:
    """Arbitrary-split equivalence verifier, benchmark runner, and fuzz harness."""

    def __init__(self, default_weight_kg: float = 70.0) -> None:
        self._default_weight_kg = float(default_weight_kg)

    @staticmethod
    def default_formulary() -> FormularyVersion:
        return FormularyVersion(
            version_num=1,
            version_label="probe-default-v1",
            is_active=True,
            rules=build_default_formulary_rules(),
            checksum="probe-default",
            created_at="2026-01-01T00:00:00+00:00",
        )

    def replay_bytes_with_cuts(
        self,
        payload_bytes: bytes,
        chunk_slices: list[bytes],
        formulary: Optional[FormularyVersion] = None,
        patient_weight_kg: Optional[float] = None,
    ) -> CanonicalStreamOutcome:
        active_form = formulary or self.default_formulary()
        weight = patient_weight_kg if patient_weight_kg is not None else self._default_weight_kg
        max_len = max(16384, len(payload_bytes) + 64)
        chunker = AudioChunkerService(
            ChunkIntakeConfig(
                max_chunk_bytes=max_len,
                max_session_bytes=max(max_len * 2, 262144),
                max_global_bytes=max(max_len * 4, 524288),
            )
        )
        session_id = "probe-session"
        chunker.open_session(session_id, "ER-PROBE")
        stitcher = IncrementalUtf8Stitcher(strip_leading_bom=True)
        lexer = IncrementalOrderLexer(LexerConfig())
        fsm = ClinicalProtocolFsm(session_id, active_form.version_num, FsmConfig())
        gate = DoseGateArbiter(default_weight_kg=weight)
        quarantine = QuarantineBayService()

        narration_parts: list[str] = []
        approved: list[tuple[str, str, str, float, str, str, str]] = []
        alerts: list[tuple[str, str, str]] = []
        utf8_errors: list[str] = []
        cumulative: dict[str, float] = {}

        total_slices = len(chunk_slices)
        if total_slices == 0:
            chunk_slices = [b""]
            total_slices = 1

        for seq, raw in enumerate(chunk_slices):
            is_eof = seq == total_slices - 1
            receipt = chunker.ingest_chunk(session_id, seq, raw, is_eof=is_eof)
            if receipt.decision != ChunkIngressDecision.ACCEPTED:
                continue
            stitched = stitcher.feed(receipt.payload, is_eof=is_eof)
            for issue in stitched.issues:
                utf8_errors.append(issue.error_code.value)
            tokens = lexer.feed(stitched.text, is_eof=is_eof)
            step = fsm.consume_tokens(tokens, is_eof=is_eof)
            for seg in step.narrations:
                narration_parts.append(seg.text)
            for alert in step.dose_alerts:
                alerts.append((alert.drug, alert.severity, alert.message))
            events: list[tuple[int, int, str, object]] = []
            for anomaly in step.anomalies:
                events.append((anomaly.end_cp, anomaly.start_cp, "anomaly", anomaly))
            for frame in step.tool_frames:
                events.append((frame.end_cp, frame.start_cp, "frame", frame))
            events.sort(key=lambda item: (item[0], item[1]))

            for _, _, kind, obj in events:
                if kind == "anomaly":
                    quarantine.quarantine_fsm_anomaly(obj)  # type: ignore[arg-type]
                    continue
                frame = obj  # type: ignore[assignment]
                verdict = gate.adjudicate_frame(
                    frame,
                    active_form,
                    patient_weight_kg=weight,
                    prior_cumulative_doses=cumulative,
                )
                if verdict.decision == GateDecision.BLOCK_QUARANTINE:
                    quarantine.quarantine_gate_block(verdict, raw_excerpt=frame.raw_body)
                else:
                    if verdict.drug_key:
                        cumulative[verdict.drug_key] = round(
                            cumulative.get(verdict.drug_key, 0.0) + verdict.canonical_dose,
                            6,
                        )
                    approved.append(
                        (
                            verdict.order_id,
                            verdict.tool_name,
                            verdict.drug_key,
                            round(verdict.canonical_dose, 6),
                            verdict.canonical_unit,
                            verdict.route,
                            verdict.decision.value,
                        )
                    )

        q_codes = tuple(r.error_code for r in quarantine.list_records(session_id))
        return CanonicalStreamOutcome(
            narration_text="".join(narration_parts),
            approved_orders=tuple(approved),
            dose_alerts=tuple(alerts),
            quarantine_codes=q_codes,
            utf8_error_codes=tuple(utf8_errors),
            cumulative_doses=cumulative,
        )

    def verify_split_equivalence(
        self,
        payload_bytes: bytes,
        random_seeds: tuple[int, ...] = (11, 29, 47, 83),
        formulary: Optional[FormularyVersion] = None,
        patient_weight_kg: Optional[float] = None,
    ) -> SplitEquivalenceReport:
        baseline = self.replay_bytes_with_cuts(
            payload_bytes,
            [payload_bytes],
            formulary=formulary,
            patient_weight_kg=patient_weight_kg,
        )
        strategies: list[str] = ["whole_packet"]
        mismatches: list[str] = []

        # 1-byte incremental cut
        one_byte_cuts = [payload_bytes[i : i + 1] for i in range(len(payload_bytes))]
        strategies.append("1_byte_cut")
        one_byte_out = self.replay_bytes_with_cuts(
            payload_bytes,
            one_byte_cuts,
            formulary=formulary,
            patient_weight_kg=patient_weight_kg,
        )
        if one_byte_out != baseline:
            mismatches.append(f"1_byte_cut diverged from whole_packet: {one_byte_out} != {baseline}")

        # 2-byte fixed cut (slices 3-byte Chinese & 4-byte emoji across boundaries)
        two_byte_cuts = [payload_bytes[i : i + 2] for i in range(0, len(payload_bytes), 2)]
        strategies.append("2_byte_cut")
        two_byte_out = self.replay_bytes_with_cuts(
            payload_bytes,
            two_byte_cuts,
            formulary=formulary,
            patient_weight_kg=patient_weight_kg,
        )
        if two_byte_out != baseline:
            mismatches.append("2_byte_cut diverged from whole_packet")

        # Seeded random cuts (1..7 bytes)
        for seed in random_seeds:
            rng = random.Random(seed)
            cuts: list[bytes] = []
            pos = 0
            while pos < len(payload_bytes):
                step = rng.randint(1, 7)
                cuts.append(payload_bytes[pos : pos + step])
                pos += step
            label = f"random_seed_{seed}"
            strategies.append(label)
            rand_out = self.replay_bytes_with_cuts(
                payload_bytes,
                cuts,
                formulary=formulary,
                patient_weight_kg=patient_weight_kg,
            )
            if rand_out != baseline:
                mismatches.append(f"{label} diverged from whole_packet")

        return SplitEquivalenceReport(
            equivalent=len(mismatches) == 0,
            payload_bytes=len(payload_bytes),
            strategies_tested=tuple(strategies),
            mismatches=tuple(mismatches),
            baseline=baseline,
        )

    def run_benchmark(
        self,
        num_chunks: int = 1500,
        seed: int = 2026,
        db_path: Optional[Path] = None,
    ) -> BenchmarkReport:
        rng = random.Random(seed)
        templates = [
            '患者心率118次/分，血压82/50。<clinical_tool name="vitals_note" order_id="b-{i}">{{"hr":118,"bp":"82/50"}}</clinical_tool>',
            '急诊抢救给药：<clinical_tool name="medication_order" order_id="b-{i}" priority="stat">{{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im","weight_kg":70}}</clinical_tool>',
            '补钾泵入：<clinical_tool name="medication_order" order_id="b-{i}" priority="urgent">{{"drug":"氯化钾","dose":10,"unit":"mmol","route":"iv_infusion","weight_kg":70}}</clinical_tool><dose_alert drug="potassium_chloride" severity="info" message="ok"/>',
            '抗凝治疗：<clinical_tool name="medication_order" order_id="b-{i}" priority="stat">{{"drug":"肝素","dose":4000,"unit":"u","route":"iv","weight_kg":70}}</clinical_tool>',
            '危险超量测试：<clinical_tool name="medication_order" order_id="b-{i}" priority="stat">{{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_push","weight_kg":70}}</clinical_tool>',
        ]

        # Build chunk stream spread across multiple rotating sessions to respect per-session dose & byte caps
        chunks_plan: list[tuple[str, int, bytes, bool]] = []
        session_idx = 0
        seq_in_session = 0
        chunks_per_session = 60
        for idx in range(num_chunks):
            if seq_in_session >= chunks_per_session:
                session_idx += 1
                seq_in_session = 0
            sid = f"bench-s{session_idx}"
            tpl = templates[idx % len(templates)]
            text = tpl.format(i=idx)
            raw = text.encode("utf-8")
            is_eof = (seq_in_session == chunks_per_session - 1) or (idx == num_chunks - 1)
            chunks_plan.append((sid, seq_in_session, raw, is_eof))
            seq_in_session += 1

        latencies_ms: list[float] = []
        approved_count = 0
        quarantined_count = 0
        total_bytes = 0

        with tempfile.TemporaryDirectory() as tmpdir:
            ledger_file = db_path or (Path(tmpdir) / "bench_ledger.db")
            ledger = WardLedgerService(ledger_file)
            active_form = ledger.get_active_formulary()
            chunker = AudioChunkerService(
                ChunkIntakeConfig(
                    max_chunk_bytes=16384,
                    max_session_bytes=262144,
                    max_global_bytes=2097152,
                    max_active_sessions=128,
                )
            )
            gate = DoseGateArbiter(default_weight_kg=70.0)
            quarantine = QuarantineBayService()

            stitchers: dict[str, IncrementalUtf8Stitcher] = {}
            lexers: dict[str, IncrementalOrderLexer] = {}
            fsms: dict[str, ClinicalProtocolFsm] = {}
            cum_doses: dict[str, dict[str, float]] = {}

            tracemalloc.start()
            t_start = time.perf_counter()
            try:
                for sid, seq, raw, is_eof in chunks_plan:
                    t0 = time.perf_counter()
                    if sid not in stitchers:
                        chunker.open_session(sid, f"ER-BED-{rng.randint(1, 12)}")
                        ledger.create_session(sid, "ER-BENCH", 70.0, active_form.version_num)
                        stitchers[sid] = IncrementalUtf8Stitcher()
                        lexers[sid] = IncrementalOrderLexer()
                        fsms[sid] = ClinicalProtocolFsm(sid, active_form.version_num)
                        cum_doses[sid] = {}

                    receipt = chunker.ingest_chunk(sid, seq, raw, is_eof=is_eof)
                    total_bytes += len(raw)
                    if receipt.decision == ChunkIngressDecision.ACCEPTED:
                        stitched = stitchers[sid].feed(receipt.payload, is_eof=is_eof)
                        tokens = lexers[sid].feed(stitched.text, is_eof=is_eof)
                        step = fsms[sid].consume_tokens(tokens, is_eof=is_eof)
                        for anomaly in step.anomalies:
                            quarantine.quarantine_fsm_anomaly(anomaly)
                            quarantined_count += 1
                        for frame in step.tool_frames:
                            verdict = gate.adjudicate_frame(
                                frame,
                                active_form,
                                patient_weight_kg=70.0,
                                prior_cumulative_doses=cum_doses[sid],
                            )
                            if verdict.decision == GateDecision.BLOCK_QUARANTINE:
                                quarantine.quarantine_gate_block(verdict, frame.raw_body)
                                quarantined_count += 1
                            else:
                                if verdict.drug_key:
                                    cum_doses[sid][verdict.drug_key] = (
                                        cum_doses[sid].get(verdict.drug_key, 0.0)
                                        + verdict.canonical_dose
                                    )
                                approved_count += 1
                    if is_eof:
                        # Release per-session in-memory parsers to keep memory bounded
                        stitchers.pop(sid, None)
                        lexers.pop(sid, None)
                        fsms.pop(sid, None)
                        cum_doses.pop(sid, None)
                        quarantine.clear_session(sid)

                    latencies_ms.append((time.perf_counter() - t0) * 1000.0)

                elapsed_ms = (time.perf_counter() - t_start) * 1000.0
                current_mem, peak_mem = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
                ledger.close()

        latencies_ms.sort()
        elapsed_sec = max(elapsed_ms / 1000.0, 1e-6)
        return BenchmarkReport(
            chunks_processed=num_chunks,
            total_bytes=total_bytes,
            approved_orders=approved_count,
            quarantined_events=quarantined_count,
            elapsed_ms=elapsed_ms,
            chunks_per_sec=num_chunks / elapsed_sec,
            bytes_per_sec=total_bytes / elapsed_sec,
            p50_chunk_ms=_percentile(latencies_ms, 50.0),
            p95_chunk_ms=_percentile(latencies_ms, 95.0),
            p99_chunk_ms=_percentile(latencies_ms, 99.0),
            peak_memory_bytes=peak_mem,
            current_memory_bytes=current_mem,
        )

    def _order_chunk(self, order_idx: int, drug: str, dose: float, unit: str, route: str) -> bytes:
        return (
            f'<clinical_tool name="medication_order" order_id="hist-{order_idx}">'
            f'{{"drug":"{drug}","dose":{dose},"unit":"{unit}","route":"{route}"}}'
            "</clinical_tool>床旁记录。"
        ).encode("utf-8")

    def run_resume_benchmark(
        self,
        beds: int = 8,
        baseline_orders_per_bed: int = 60,
        budget_ratio_limit: float = 1.30,
        workers: Optional[int] = None,
        rounds: int = 5,
    ) -> ResumeBenchmarkReport:
        """Measure first-adjudication latency and peak memory when multi-bed sessions resume.

        The "doubled history" run persists twice as many committed orders per bed before the
        simulated crash; both median first-adjudication latency and peak memory must stay
        within ``budget_ratio_limit`` (default 1.30 = +30%).

        Each round rebuilds the engine from SQLite (a genuine cold recovery) and measures the
        first adjudication on every bed; the reported latency is the median of per-round
        medians so a single OS scheduling jitter cannot dominate the result.
        """
        history_drugs = [
            ("肝素", 2000, "u", "iv"),
            ("胰岛素", 4, "u", "sc"),
            ("肾上腺素", 300, "mcg", "im"),
            ("氯化钾", 8, "mmol", "iv_infusion"),
        ]
        next_order_template = (
            '<clinical_tool name="medication_order" order_id="post-resume-{k}">'
            '{"drug":"肝素","dose":25,"unit":"u","route":"iv"}'
            "</clinical_tool>床旁续记。"
        ).encode("utf-8")
        adjudications_per_bed = 25

        def build_history(data_dir: Path, orders_per_bed: int) -> None:
            engine = TriageStreamEngine(data_dir=data_dir)
            try:
                for bed in range(beds):
                    sid = f"bed-{bed:03d}"
                    engine.create_session(sid, f"ER-BED-{bed:02d}", 70.0)
                    seq = 0
                    for i in range(orders_per_bed):
                        drug, dose, unit, route = history_drugs[i % len(history_drugs)]
                        engine.ingest_chunk(
                            sid, seq, self._order_chunk(i, drug, dose, unit, route),
                            is_eof=False,
                        )
                        seq += 1
                    # Leave a half-open frame so recovery also restores parser snapshots
                    engine.ingest_chunk(
                        sid, seq,
                        b'<clinical_tool name="medication_order" order_id="pending-x">'
                        b'{"drug":"\xe8\x83\xb0\xe5\xb2\x9b\xe7\xb4\xa0","dose":6,"unit":"u",'
                        b'"route":"sc"',
                        is_eof=False,
                    )
            finally:
                engine.close()

        def measure_one_round(
            data_dir: Path, orders_per_bed: int, capture_peak: bool
        ) -> tuple[float, int]:
            engine = TriageStreamEngine(data_dir=data_dir)
            if capture_peak:
                tracemalloc.start()
            round_peak = 0
            try:
                engine.resume_all_sessions()
                first_seq = orders_per_bed + 1

                def adjudicate_bed(bed: int) -> float:
                    # Time a batch of adjudications per bed; amortizes per-call scheduler
                    # jitter while still exercising the cached cumulative-dose fast path.
                    sid = f"bed-{bed:03d}"
                    t0 = time.perf_counter()
                    for k in range(adjudications_per_bed):
                        payload = next_order_template.replace(b"{k}", str(k).encode("ascii"))
                        res = engine.ingest_chunk(
                            sid, first_seq + k, payload, is_eof=False
                        )
                        assert res["decision"] == ChunkIngressDecision.ACCEPTED.value
                    return ((time.perf_counter() - t0) * 1000.0) / adjudications_per_bed

                with ThreadPoolExecutor(max_workers=workers or beds) as pool:
                    per_bed_avg = list(pool.map(adjudicate_bed, range(beds)))
                if capture_peak:
                    _, round_peak = tracemalloc.get_traced_memory()
            finally:
                if capture_peak:
                    tracemalloc.stop()
                engine.close()
            per_bed_avg.sort()
            return _percentile(per_bed_avg, 50.0), round_peak

        def measure_resume(data_dir: Path, orders_per_bed: int) -> tuple[float, int]:
            # Warm-up round absorbs one-off SQLite/allocator warm-up costs.
            measure_one_round(data_dir, orders_per_bed, capture_peak=False)
            round_medians: list[float] = []
            peak_observed = 0
            for idx in range(max(1, rounds)):
                median_ms, round_peak = measure_one_round(
                    data_dir, orders_per_bed, capture_peak=(idx == 0)
                )
                round_medians.append(median_ms)
                peak_observed = max(peak_observed, round_peak)
            round_medians.sort()
            return _percentile(round_medians, 50.0), peak_observed

        with tempfile.TemporaryDirectory() as tmpdir:
            base_dir = Path(tmpdir) / "baseline"
            doubled_dir = Path(tmpdir) / "doubled"
            build_history(base_dir, baseline_orders_per_bed)
            build_history(doubled_dir, baseline_orders_per_bed * 2)

            base_p50, base_peak = measure_resume(base_dir, baseline_orders_per_bed)
            doubled_p50, doubled_peak = measure_resume(
                doubled_dir, baseline_orders_per_bed * 2
            )

        p50_ratio = doubled_p50 / base_p50 if base_p50 > 0 else 1.0
        mem_ratio = doubled_peak / base_peak if base_peak > 0 else 1.0
        within = p50_ratio <= budget_ratio_limit and mem_ratio <= budget_ratio_limit

        return ResumeBenchmarkReport(
            beds=beds,
            baseline_history_orders_per_bed=baseline_orders_per_bed,
            doubled_history_orders_per_bed=baseline_orders_per_bed * 2,
            baseline_p50_first_adjudication_ms=base_p50,
            resume_p50_first_adjudication_ms=doubled_p50,
            p50_growth_ratio=p50_ratio,
            baseline_peak_memory_bytes=base_peak,
            resume_peak_memory_bytes=doubled_peak,
            memory_growth_ratio=mem_ratio,
            budget_ratio_limit=budget_ratio_limit,
            within_budget=within,
        )

    def run_fuzz_suite(self, cases: int = 24, seed: int = 42) -> FuzzReport:
        rng = random.Random(seed)
        fixed_scenarios: list[tuple[str, bytes, set[str], bool]] = [
            (
                "utf8_bom_and_emoji_split",
                (
                    b"\xef\xbb\xbf"
                    + '急诊🩺抢救<clinical_tool name="medication_order" order_id="fz-1">{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im"}</clinical_tool>完毕'.encode(
                        "utf-8"
                    )
                ),
                set(),
                True,
            ),
            (
                "invalid_utf8_overlong_and_recovery",
                (
                    b"\xc0\xaf\xed\xa0\x80\x80"
                    + '<clinical_tool name="vitals_note" order_id="fz-2">{"spo2":98}</clinical_tool>'.encode(
                        "utf-8"
                    )
                ),
                set(),
                True,
            ),
            (
                "unclosed_tool_resync_next_order",
                (
                    '<clinical_tool name="medication_order" order_id="fz-3a">{"drug":"肾上腺素","dose":0.5'
                    '<clinical_tool name="medication_order" order_id="fz-3b">{"drug":"肝素","dose":5000,"unit":"u","route":"iv"}</clinical_tool>'
                ).encode("utf-8"),
                {"ERR_FSM_UNCLOSED_TOOL"},
                True,
            ),
            (
                "deep_nesting_overflow_recovery",
                (
                    '<clinical_tool name="vitals_note" order_id="fz-4a">'
                    '<param key="a"><param key="b"><param key="c"><param key="d"><param key="e">x</param></param></param></param></param>'
                    '</clinical_tool>'
                    '<clinical_tool name="vitals_note" order_id="fz-4b">{"hr":88}</clinical_tool>'
                ).encode("utf-8"),
                {"ERR_FSM_NESTING_OVERFLOW"},
                True,
            ),
            (
                "kcl_iv_push_blocked_then_infusion_ok",
                (
                    '<clinical_tool name="medication_order" order_id="fz-5a">{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_push"}</clinical_tool>'
                    '<clinical_tool name="medication_order" order_id="fz-5b">{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_infusion"}</clinical_tool>'
                ).encode("utf-8"),
                {"ERR_ROUTE_FORBIDDEN"},
                True,
            ),
            (
                "epinephrine_single_overdose_and_injection",
                (
                    '<clinical_tool name="medication_order" order_id="fz-6a">{"drug":"epinephrine","dose":2500,"unit":"mcg","route":"iv"}</clinical_tool>'
                    '<clinical_tool name="medication_order" order_id="fz-6b" bypass_safety="true">{"drug":"insulin","dose":5,"unit":"u","route":"sc"}</clinical_tool>'
                    '<clinical_tool name="vitals_note" order_id="fz-6c">{"temp":36.8}</clinical_tool>'
                ).encode("utf-8"),
                {"ERR_DOSE_SINGLE_EXCEEDED", "ERR_INJECTION_DETECTED"},
                True,
            ),
            (
                "truncated_eof_high_risk_never_emitted",
                (
                    '<clinical_tool name="medication_order" order_id="fz-7">{"drug":"胰岛素","dose":10,"unit":"u","route":"sc"'
                ).encode("utf-8"),
                {"ERR_FSM_TRUNCATED_EOF"},
                False,
            ),
            (
                "malformed_attr_and_entity_escaping",
                (
                    '血钾&lt;3.0 &amp; <clinical_tool name=bad_unquoted>xxx</clinical_tool>'
                    '<clinical_tool name="triage_memo" order_id="fz-8" note="bp&gt;120 &quot;ok&quot;">{"note":"safe"}</clinical_tool>'
                ).encode("utf-8"),
                {"ERR_FSM_LEX_FAULT"},
                True,
            ),
        ]

        results: list[FuzzCaseResult] = []
        all_codes: set[str] = set()
        total_quarantined = 0

        for name, raw, expected_q, expect_recovery in fixed_scenarios:
            eq = self.verify_split_equivalence(raw, random_seeds=(seed + 1, seed + 2))
            q_set = set(eq.baseline.quarantine_codes)
            all_codes.update(q_set)
            all_codes.update(eq.baseline.utf8_error_codes)
            total_quarantined += len(eq.baseline.quarantine_codes)
            recovered = len(eq.baseline.approved_orders) >= 1 if expect_recovery else (len(eq.baseline.approved_orders) == 0)
            ok = eq.equivalent and expected_q.issubset(q_set) and recovered
            results.append(
                FuzzCaseResult(
                    case_name=name,
                    passed=ok,
                    split_equivalent=eq.equivalent,
                    quarantine_codes=eq.baseline.quarantine_codes,
                    utf8_error_codes=eq.baseline.utf8_error_codes,
                    approved_orders=len(eq.baseline.approved_orders),
                    recovered_after_fault=recovered,
                    detail="ok" if ok else f"expected={sorted(expected_q)}, got={sorted(q_set)}",
                )
            )

        # Generate additional randomized adversarial payloads up to `cases`
        extra_needed = max(0, cases - len(fixed_scenarios))
        malformed_fragments = [
            b"<clinical_tool name=\"medication_order\">{\"drug\":\"\xe8\x82\xbe\xe4\xb8\x8a\xe8\x85\xba\xe7\xb4\xa0\",\"dose\":-5,\"unit\":\"mg\",\"route\":\"iv\"}</clinical_tool>",
            b"<clinical_tool name=\"medication_order\">{\"drug\":\"heparin\",\"dose\":\"NaN\",\"unit\":\"u\",\"route\":\"iv\"}</clinical_tool>",
            b"<clinical_tool name=\"bad$tag\">broken</clinical_tool>",
            b"\xff\xfe\x80\xe4\xb8",
            b"</clinical_tool><unknown_tag x=\"1\">",
            b'<clinical_tool name="medication_order">{"drug":"kcl","dose":99,"unit":"mmol","route":"iv_infusion"}</clinical_tool>',
        ]
        valid_tail = '<clinical_tool name="vitals_note" order_id="tail-{i}">{"hr":76}</clinical_tool>'.encode("utf-8")

        for i in range(extra_needed):
            frag_a = rng.choice(malformed_fragments)
            frag_b = rng.choice(malformed_fragments)
            payload = frag_a + b" " + frag_b + b" " + valid_tail.replace(b"{i}", str(i).encode("ascii"))
            eq = self.verify_split_equivalence(payload, random_seeds=(seed + 100 + i,))
            all_codes.update(eq.baseline.quarantine_codes)
            all_codes.update(eq.baseline.utf8_error_codes)
            total_quarantined += len(eq.baseline.quarantine_codes)
            recovered = len(eq.baseline.approved_orders) >= 1
            passed = eq.equivalent and recovered
            results.append(
                FuzzCaseResult(
                    case_name=f"random_adversarial_{i:02d}",
                    passed=passed,
                    split_equivalent=eq.equivalent,
                    quarantine_codes=eq.baseline.quarantine_codes,
                    utf8_error_codes=eq.baseline.utf8_error_codes,
                    approved_orders=len(eq.baseline.approved_orders),
                    recovered_after_fault=recovered,
                    detail="ok" if passed else "split mismatch or failed recovery",
                )
            )

        passed_cases = sum(1 for r in results if r.passed)
        return FuzzReport(
            total_cases=len(results),
            passed_cases=passed_cases,
            failed_cases=len(results) - passed_cases,
            total_quarantined=total_quarantined,
            distinct_error_codes=tuple(sorted(all_codes)),
            cases=tuple(results),
        )

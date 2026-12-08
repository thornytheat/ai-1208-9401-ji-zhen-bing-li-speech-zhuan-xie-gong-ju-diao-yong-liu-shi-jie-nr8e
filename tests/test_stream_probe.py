from __future__ import annotations

import unittest

from triage_order_stream.stream_probe import StreamProbeService


class TestStreamProbe(unittest.TestCase):
    def test_one_byte_random_cut_and_whole_packet_exact_equivalence(self) -> None:
        probe = StreamProbeService(default_weight_kg=70.0)
        payload = (
            b"\xef\xbb\xbf"
            + (
                '急诊抢救🩺患者过敏性休克，SpO2 < 90%。'
                '<clinical_tool name="vitals_note" order_id="eq-1">{"spo2":88,"hr":130}</clinical_tool>'
                '<clinical_tool name="medication_order" order_id="eq-2" priority="stat">'
                '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im","weight_kg":70}'
                '</clinical_tool>'
                '<dose_alert drug="epinephrine" severity="info" message="IM &lt;= 1mg" />'
                '继续观察。'
            ).encode("utf-8")
        )
        report = probe.verify_split_equivalence(payload, random_seeds=(3, 7, 19, 31))
        self.assertTrue(report.equivalent, msg=str(report.mismatches))
        self.assertEqual(len(report.baseline.approved_orders), 2)
        self.assertEqual(len(report.baseline.dose_alerts), 1)
        self.assertAlmostEqual(report.baseline.cumulative_doses["epinephrine"], 0.5, places=6)

    def test_equivalence_preserved_across_malformed_and_blocked_orders(self) -> None:
        probe = StreamProbeService(default_weight_kg=70.0)
        payload = (
            b"\xc0\xaf"
            + (
                '<clinical_tool name="medication_order" order_id="bad-1">'
                '{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_push"}'
                '</clinical_tool>'
                '<clinical_tool name="medication_order" order_id="ok-2">'
                '{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_infusion"}'
                '</clinical_tool>'
            ).encode("utf-8")
        )
        report = probe.verify_split_equivalence(payload, random_seeds=(5, 13))
        self.assertTrue(report.equivalent)
        self.assertIn("ERR_ROUTE_FORBIDDEN", report.baseline.quarantine_codes)
        self.assertEqual(len(report.baseline.approved_orders), 1)
        self.assertEqual(report.baseline.approved_orders[0][0], "ok-2")

    def test_cumulative_dose_limit_blocks_excess_in_replay(self) -> None:
        probe = StreamProbeService(default_weight_kg=70.0)
        # Potassium chloride max single=20, cumulative=60; 4x20 = 80 -> 4th blocked
        parts = [
            f'<clinical_tool name="medication_order" order_id="k-{i}">'
            f'{{"drug":"氯化钾","dose":20,"unit":"mmol","route":"iv_infusion"}}'
            f'</clinical_tool>'
            for i in range(4)
        ]
        payload = "".join(parts).encode("utf-8")
        report = probe.verify_split_equivalence(payload, random_seeds=(17,))
        self.assertTrue(report.equivalent)
        self.assertEqual(len(report.baseline.approved_orders), 3)
        self.assertEqual(report.baseline.quarantine_codes, ("ERR_DOSE_CUMULATIVE_EXCEEDED",))

    def test_benchmark_reports_throughput_p95_and_bounded_memory(self) -> None:
        probe = StreamProbeService()
        bench = probe.run_benchmark(num_chunks=240, seed=101)
        self.assertEqual(bench.chunks_processed, 240)
        self.assertGreater(bench.chunks_per_sec, 0.0)
        self.assertGreater(bench.approved_orders, 100)
        self.assertGreater(bench.quarantined_events, 0)
        self.assertGreaterEqual(bench.p95_chunk_ms, bench.p50_chunk_ms)
        self.assertGreater(bench.peak_memory_bytes, 0)
        self.assertLess(bench.peak_memory_bytes, 64 * 1024 * 1024)

    def test_fuzz_suite_all_cases_pass_with_distinct_error_codes(self) -> None:
        probe = StreamProbeService()
        fuzz = probe.run_fuzz_suite(cases=16, seed=77)
        self.assertEqual(fuzz.total_cases, 16)
        self.assertEqual(fuzz.failed_cases, 0, msg=str([c for c in fuzz.cases if not c.passed]))
        self.assertGreaterEqual(len(fuzz.distinct_error_codes), 6)
        self.assertGreater(fuzz.total_quarantined, 10)

    def test_empty_payload_handled_cleanly(self) -> None:
        probe = StreamProbeService()
        report = probe.verify_split_equivalence(b"", random_seeds=(1,))
        self.assertTrue(report.equivalent)
        self.assertEqual(report.baseline.approved_orders, ())
        self.assertEqual(report.baseline.quarantine_codes, ())


if __name__ == "__main__":
    unittest.main()

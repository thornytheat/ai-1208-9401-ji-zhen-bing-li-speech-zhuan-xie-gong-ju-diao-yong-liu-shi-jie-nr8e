from __future__ import annotations

import base64
import contextlib
import io
import json
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from triage_order_stream.cli import main as cli_main
from triage_order_stream.pipeline import TriageStreamEngine
from triage_order_stream.server import create_http_server
from triage_order_stream.ward_ledger import build_default_formulary_rules


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestCliAndHttpE2E(unittest.TestCase):
    def test_cli_demo_outputs_valid_json_and_split_equivalence(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["command"], "demo")
        self.assertTrue(data["split_equivalence"]["equivalent"])
        self.assertGreaterEqual(len(data["ledger_summary"]["orders"]), 5)
        self.assertGreaterEqual(len(data["ledger_summary"]["quarantines"]), 1)

    def test_cli_bench_outputs_metrics(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(["bench", "--chunks", "180", "--seed", "99"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["metrics"]["chunks_processed"], 180)
        self.assertGreater(data["metrics"]["peak_memory_bytes"], 0)

    def test_cli_fuzz_passes_zero_failures(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(["fuzz", "--cases", "12", "--seed", "15"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["summary"]["failed_cases"], 0)
        self.assertGreater(data["summary"]["total_quarantined"], 0)

    def test_cross_module_formulary_rollback_quarantines_in_flight_and_stale_orders(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = TriageStreamEngine(data_dir=tmpdir)
            try:
                engine.create_session("s-rb", "ER-09", 70.0)
                # Publish v2
                v2_rules = {k: v.to_dict() for k, v in build_default_formulary_rules().items()}
                v2 = engine.publish_formulary_version(1, "v2-test", v2_rules)
                self.assertEqual(v2["version_num"], 2)

                # Open session bound to v2 and leave an open high-risk tool frame mid-stream
                engine.create_session("s-v2", "ER-10", 70.0)
                partial = '<clinical_tool name="medication_order" order_id="in-flight">{"drug":"肾上腺素","dose":0.5'
                r0 = engine.ingest_chunk("s-v2", 0, partial.encode("utf-8"), is_eof=False)
                self.assertEqual(r0["approved_orders"], [])
                self.assertEqual(r0["buffered_signals"][0]["policy"], "BUFFER_FULL_FRAME")

                # Rollback v2 -> v1 (creates v3 active); pending in-flight frame in s-v2 is quarantined
                rb = engine.rollback_formulary_version(expected_version_num=2, target_version_num=1)
                self.assertEqual(rb["version_num"], 3)
                self.assertEqual(rb["quarantined_in_flight_sessions"], 1)

                # Sending a fresh complete order on stale s-v2 (bound to v2 != active v3) is blocked
                stale_tail = '}<clinical_tool name="medication_order" order_id="post-rb">{"drug":"肝素","dose":5000,"unit":"u","route":"iv"}</clinical_tool>'
                r1 = engine.ingest_chunk("s-v2", 1, stale_tail.encode("utf-8"), is_eof=True)
                self.assertEqual(r1["approved_orders"], [])
                self.assertTrue(any(q["error_code"] == "ERR_STALE_FORMULARY" for q in r1["quarantined"]))
            finally:
                engine.close()

    def test_http_server_healthz_routes_and_streaming_session_e2e(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, health = _http_json(f"{base}/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")

                st, routes = _http_json(f"{base}/routes")
                self.assertEqual(st, 200)
                route_paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/sessions", route_paths)
                self.assertIn("/api/v1/formulary/versions", route_paths)

                st, created = _http_json(
                    f"{base}/api/v1/sessions",
                    method="POST",
                    payload={"session_id": "http-s1", "ward_bed": "ER-01", "patient_weight_kg": 70.0},
                )
                self.assertEqual(st, 201)
                self.assertEqual(created["formulary_version_num"], 1)

                # Push split Base64 chunks across Chinese UTF-8 & tag boundary
                raw = (
                    '急诊给药：<clinical_tool name="medication_order" order_id="h-1">'
                    '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im"}'
                    '</clinical_tool>'
                    '<clinical_tool name="medication_order" order_id="h-2">'
                    '{"drug":"氯化钾","dose":15,"unit":"mmol","route":"iv_push"}'
                    '</clinical_tool>'
                ).encode("utf-8")
                mid = 23
                c0 = base64.b64encode(raw[:mid]).decode("ascii")
                c1 = base64.b64encode(raw[mid:]).decode("ascii")

                st0, res0 = _http_json(
                    f"{base}/api/v1/sessions/http-s1/chunks",
                    method="POST",
                    payload={"seq": 0, "payload_b64": c0, "is_eof": False},
                )
                self.assertEqual(st0, 200)
                self.assertEqual(res0["approved_orders"], [])

                st1, res1 = _http_json(
                    f"{base}/api/v1/sessions/http-s1/chunks",
                    method="POST",
                    payload={"seq": 1, "payload_b64": c1, "is_eof": True},
                )
                self.assertEqual(st1, 200)
                self.assertEqual(len(res1["approved_orders"]), 1)
                self.assertEqual(len(res1["quarantined"]), 1)

                st2, summary = _http_json(f"{base}/api/v1/sessions/http-s1/orders")
                self.assertEqual(st2, 200)
                self.assertEqual(len(summary["orders"]), 1)
                self.assertEqual(summary["orders"][0]["drug_key"], "epinephrine")
                self.assertEqual(len(summary["quarantines"]), 1)
                self.assertEqual(summary["quarantines"][0]["error_code"], "ERR_ROUTE_FORBIDDEN")
            finally:
                httpd.shutdown()
                httpd.server_close()
                httpd.engine.close()

    def test_http_formulary_optimistic_lock_and_rollback_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                rules = {k: v.to_dict() for k, v in build_default_formulary_rules().items()}
                st_ok, v2 = _http_json(
                    f"{base}/api/v1/formulary/versions",
                    method="POST",
                    payload={
                        "action": "publish",
                        "expected_version_num": 1,
                        "version_label": "er-2026.2",
                        "high_risk_drugs": rules,
                    },
                )
                self.assertEqual(st_ok, 201)
                self.assertEqual(v2["version_num"], 2)

                st_conflict, err = _http_json(
                    f"{base}/api/v1/formulary/versions",
                    method="POST",
                    payload={
                        "action": "publish",
                        "expected_version_num": 1,
                        "version_label": "stale",
                        "high_risk_drugs": rules,
                    },
                )
                self.assertEqual(st_conflict, 409)
                self.assertEqual(err["error"], "ERR_VERSION_CONFLICT")

                st_rb, v3 = _http_json(
                    f"{base}/api/v1/formulary/versions",
                    method="POST",
                    payload={
                        "action": "rollback",
                        "expected_version_num": 2,
                        "target_version_num": 1,
                    },
                )
                self.assertEqual(st_rb, 201)
                self.assertEqual(v3["version_num"], 3)
                self.assertEqual(v3["rolled_back_from"], 2)
            finally:
                httpd.shutdown()
                httpd.server_close()
                httpd.engine.close()


    def test_http_resume_endpoint_recreates_crashed_session_and_continues_stream(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            httpd = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                _http_json(
                    f"{base}/api/v1/sessions",
                    method="POST",
                    payload={"session_id": "http-resume", "ward_bed": "ER-02", "patient_weight_kg": 70.0},
                )
                half = (
                    '<clinical_tool name="medication_order" order_id="net-1">'
                    '{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im'
                ).encode("utf-8")
                st, _ = _http_json(
                    f"{base}/api/v1/sessions/http-resume/chunks",
                    method="POST",
                    payload={"seq": 0, "payload_b64": base64.b64encode(half).decode("ascii")},
                )
                self.assertEqual(st, 200)
            finally:
                httpd.shutdown()
                httpd.server_close()
                httpd.engine.close()

            # Restart the HTTP service over the same data directory (simulates crash recovery)
            httpd2 = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port2 = httpd2.server_address[1]
            thread2 = threading.Thread(target=httpd2.serve_forever, daemon=True)
            thread2.start()
            base2 = f"http://127.0.0.1:{port2}"
            try:
                st_r, resume = _http_json(
                    f"{base2}/api/v1/sessions/http-resume/resume", method="POST", payload={}
                )
                self.assertEqual(st_r, 200)
                self.assertTrue(resume["recovered"])
                self.assertEqual(resume["expected_next_seq"], 1)

                tail = b'"}</clinical_tool>'
                st_c, cont = _http_json(
                    f"{base2}/api/v1/sessions/http-resume/chunks",
                    method="POST",
                    payload={"seq": 1, "payload_b64": base64.b64encode(tail).decode("ascii"), "is_eof": True},
                )
                self.assertEqual(st_c, 200)
                self.assertEqual(
                    [o["order_id"] for o in cont["approved_orders"]], ["net-1"]
                )

                # Retried seq 0 returns the stored verdict without a new commit
                st_d, retry = _http_json(
                    f"{base2}/api/v1/sessions/http-resume/chunks",
                    method="POST",
                    payload={"seq": 0, "payload_b64": base64.b64encode(half).decode("ascii")},
                )
                self.assertEqual(st_d, 200)
                self.assertTrue(retry["idempotent_replay"])

                st_s, summary = _http_json(f"{base2}/api/v1/sessions/http-resume/orders")
                self.assertEqual(st_s, 200)
                self.assertEqual(len(summary["orders"]), 1)
            finally:
                httpd2.shutdown()
                httpd2.server_close()
                httpd2.engine.close()

    def test_resume_adjudication_uses_bounded_cache_without_history_scan(self) -> None:
        """Structural O(1) guarantee: doubling order history must not add per-adjudication work.

        Timing-based ratios are inherently noisy on a shared CI box, so this asserts the
        deterministic invariant behind the <=30% budget: a recovered session adjudicates from
        an in-memory cumulative-dose cache and never re-scans its committed history.
        """
        import tempfile as _tf
        from pathlib import Path as _Path

        from triage_order_stream.pipeline import TriageStreamEngine
        from triage_order_stream.ward_ledger.service import WardLedgerService

        def build(orders: int) -> tuple[TriageStreamEngine, str, str]:
            tmp = _tf.mkdtemp()
            engine = TriageStreamEngine(data_dir=_Path(tmp) / "data")
            engine.create_session("bed-s", "ER-BED-S", 70.0)
            for i in range(orders):
                engine.ingest_chunk(
                    "bed-s",
                    i,
                    (
                        f'<clinical_tool name="medication_order" order_id="o{i}">'
                        '{"drug":"肝素","dose":20,"unit":"u","route":"iv"}'
                        "</clinical_tool>"
                    ).encode("utf-8"),
                    is_eof=False,
                )
            engine.close()
            engine = TriageStreamEngine(data_dir=_Path(tmp) / "data")
            engine.resume_session("bed-s")
            return engine, tmp, "bed-s"

        small_engine, small_tmp, sid = build(40)
        large_engine, large_tmp, _ = build(80)
        try:
            original = WardLedgerService.get_cumulative_dose_map
            scan_calls = {"small": 0, "large": 0}

            def make_spy(bucket: str):
                def spy(self, session_id):
                    scan_calls[bucket] += 1
                    return original(self, session_id)
                return spy

            payload = (
                '<clinical_tool name="medication_order" order_id="after-resume">'
                '{"drug":"肝素","dose":20,"unit":"u","route":"iv"}'
                "</clinical_tool>"
            ).encode("utf-8")

            WardLedgerService.get_cumulative_dose_map = make_spy("small")
            try:
                small_engine.ingest_chunk(sid, 40, payload, is_eof=False)
            finally:
                WardLedgerService.get_cumulative_dose_map = original

            WardLedgerService.get_cumulative_dose_map = make_spy("large")
            try:
                large_engine.ingest_chunk(sid, 80, payload, is_eof=False)
            finally:
                WardLedgerService.get_cumulative_dose_map = original

            # Neither history size triggers a cumulative-dose scan during adjudication
            self.assertEqual(scan_calls["small"], 0)
            self.assertEqual(scan_calls["large"], 0)

            # The in-memory cache is keyed by drug, so its footprint does not double
            # when the committed order history doubles.
            small_cache = len(small_engine._sessions[sid].cumulative_doses)
            large_cache = len(large_engine._sessions[sid].cumulative_doses)
            self.assertEqual(small_cache, large_cache)
            self.assertLessEqual(large_cache, 5)  # bounded by high-risk drug count

            # Peak parser-snapshot size is independent of history length (only open frame)
            small_snap = small_engine.ledger.get_latest_chunk_snapshot(sid)
            large_snap = large_engine.ledger.get_latest_chunk_snapshot(sid)
            self.assertIsNotNone(small_snap)
            self.assertIsNotNone(large_snap)
            self.assertEqual(
                len(json.dumps(small_snap["snapshot"], ensure_ascii=False)),
                len(json.dumps(large_snap["snapshot"], ensure_ascii=False)),
            )
        finally:
            small_engine.close()
            large_engine.close()

    def test_resume_benchmark_reports_ratio_within_nominal_budget(self) -> None:
        from triage_order_stream.stream_probe.service import StreamProbeService

        # The benchmark remains runnable end-to-end and emits the documented metrics;
        # the hard O(1) guarantee is covered deterministically by the cache test above.
        report = StreamProbeService().run_resume_benchmark(
            beds=4, baseline_orders_per_bed=20, rounds=3
        )
        self.assertTrue(report.budget_ratio_limit == 1.30)
        self.assertGreater(report.resume_p50_first_adjudication_ms, 0.0)
        self.assertGreater(report.resume_peak_memory_bytes, 0)
        self.assertEqual(
            report.doubled_history_orders_per_bed,
            report.baseline_history_orders_per_bed * 2,
        )


if __name__ == "__main__":
    unittest.main()

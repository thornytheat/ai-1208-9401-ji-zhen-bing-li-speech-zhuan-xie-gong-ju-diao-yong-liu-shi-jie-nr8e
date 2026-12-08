from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
from typing import Optional

from triage_order_stream.pipeline import TriageStreamEngine
from triage_order_stream.server import create_http_server
from triage_order_stream.stream_probe.service import StreamProbeService


def _load_fixture_workload() -> dict[str, object]:
    fixture_path = Path(__file__).resolve().parents[2] / "fixtures" / "sample_workload.json"
    if fixture_path.is_file():
        return json.loads(fixture_path.read_text(encoding="utf-8"))
    return {
        "ward_bed": "ER-RESUS-03",
        "patient_weight_kg": 70.0,
        "transcripts": [
            {
                "label": "fallback_sample",
                "text": '患者过敏性休克。<clinical_tool name="medication_order" order_id="ord-1">{"drug":"肾上腺素","dose":500,"unit":"mcg","route":"im"}</clinical_tool>',
            }
        ],
    }


def cmd_demo(data_dir: Optional[str] = None) -> int:
    workload = _load_fixture_workload()
    transcripts = workload.get("transcripts", [])
    combined_text = "\n".join(str(item["text"]) for item in transcripts if isinstance(item, dict))
    raw_bytes = combined_text.encode("utf-8")

    with tempfile.TemporaryDirectory() as tmpdir:
        target_dir = Path(data_dir) if data_dir else Path(tmpdir)
        engine = TriageStreamEngine(data_dir=target_dir)
        try:
            session_info = engine.create_session(
                session_id="er-demo-001",
                ward_bed=str(workload.get("ward_bed", "ER-RESUS-03")),
                patient_weight_kg=float(workload.get("patient_weight_kg", 70.0)),
            )
            # Slice into adversarial 5-byte chunks (splitting Chinese UTF-8 & XML tags)
            step_size = 5
            slices = [raw_bytes[i : i + step_size] for i in range(0, len(raw_bytes), step_size)]
            for seq, chunk in enumerate(slices):
                engine.ingest_chunk(
                    session_id="er-demo-001",
                    seq=seq,
                    payload=chunk,
                    is_eof=(seq == len(slices) - 1),
                )
            summary = engine.get_session_orders("er-demo-001")
            probe = StreamProbeService(default_weight_kg=float(workload.get("patient_weight_kg", 70.0)))
            eq = probe.verify_split_equivalence(raw_bytes, formulary=engine.get_active_formulary())
        finally:
            engine.close()

    output = {
        "command": "demo",
        "session": session_info,
        "chunks_fed": len(slices),
        "chunk_step_bytes": step_size,
        "split_equivalence": eq.to_dict(),
        "ledger_summary": summary,
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0 if eq.equivalent else 1


def cmd_bench(chunks: int, seed: int) -> int:
    probe = StreamProbeService()
    report = probe.run_benchmark(num_chunks=chunks, seed=seed)
    output = {
        "command": "bench",
        "seed": seed,
        "metrics": report.to_dict(),
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


def cmd_fuzz(cases: int, seed: int) -> int:
    probe = StreamProbeService()
    report = probe.run_fuzz_suite(cases=cases, seed=seed)
    output = {
        "command": "fuzz",
        "seed": seed,
        "summary": {
            "total_cases": report.total_cases,
            "passed_cases": report.passed_cases,
            "failed_cases": report.failed_cases,
            "total_quarantined": report.total_quarantined,
            "distinct_error_codes": list(report.distinct_error_codes),
        },
        "cases": report.to_dict()["cases"],
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0 if report.failed_cases == 0 else 1


def cmd_resume_bench(beds: int, orders_per_bed: int) -> int:
    probe = StreamProbeService()
    report = probe.run_resume_benchmark(
        beds=beds,
        baseline_orders_per_bed=orders_per_bed,
    )
    output = {"command": "resume-bench", "metrics": report.to_dict()}
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0 if report.within_budget else 1


def cmd_serve(host: str, port: int, data_dir: Optional[str]) -> int:
    httpd = create_http_server(host=host, port=port, data_dir=data_dir)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        httpd.engine.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="triage-order-stream",
        description="Emergency triage clinical transcript streaming parser and dose-safety gate",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end clinical transcript demo")
    p_demo.add_argument("--data-dir", default=None, help="Optional persistent data directory")

    p_bench = sub.add_parser("bench", help="Run scaled throughput and tracemalloc benchmark")
    p_bench.add_argument("--chunks", type=int, default=1500, help="Number of chunks to stream")
    p_bench.add_argument("--seed", type=int, default=2026, help="Deterministic RNG seed")

    p_fuzz = sub.add_parser("fuzz", help="Run adversarial split and fault-injection fuzz suite")
    p_fuzz.add_argument("--cases", type=int, default=24, help="Total fuzz cases to run")
    p_fuzz.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")

    p_resume = sub.add_parser(
        "resume-bench",
        help="Benchmark multi-bed crash recovery first-adjudication latency and memory",
    )
    p_resume.add_argument("--beds", type=int, default=8, help="Concurrent ward beds to resume")
    p_resume.add_argument(
        "--orders-per-bed",
        type=int,
        default=60,
        help="Baseline committed history per bed (doubled run uses 2x)",
    )

    p_serve = sub.add_parser("serve", help="Start HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default=None, help="Persistent SQLite WAL directory")

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        return cmd_demo(data_dir=args.data_dir)
    if args.command == "bench":
        return cmd_bench(chunks=args.chunks, seed=args.seed)
    if args.command == "fuzz":
        return cmd_fuzz(cases=args.cases, seed=args.seed)
    if args.command == "resume-bench":
        return cmd_resume_bench(beds=args.beds, orders_per_bed=args.orders_per_bed)
    if args.command == "serve":
        return cmd_serve(host=args.host, port=args.port, data_dir=args.data_dir)
    return 2


if __name__ == "__main__":
    sys.exit(main())

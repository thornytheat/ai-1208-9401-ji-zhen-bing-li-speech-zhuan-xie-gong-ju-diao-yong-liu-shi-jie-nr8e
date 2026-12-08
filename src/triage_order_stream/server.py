from __future__ import annotations

import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from typing import Any, Optional
from urllib.parse import urlparse

from triage_order_stream.pipeline import TriageStreamEngine
from triage_order_stream.ward_ledger.contracts import FormularyConflictError

_SESSION_CHUNKS_RE = re.compile(r"^/api/v1/sessions/([^/]+)/chunks$")
_SESSION_ORDERS_RE = re.compile(r"^/api/v1/sessions/([^/]+)/orders$")
_SESSION_ABORT_RE = re.compile(r"^/api/v1/sessions/([^/]+)/abort$")
_SESSION_RESUME_RE = re.compile(r"^/api/v1/sessions/([^/]+)/resume$")

ROUTE_MANIFEST: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Service health and active formulary status"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API routes"},
    {"method": "POST", "path": "/api/v1/sessions", "summary": "Open a new clinical transcript stream session"},
    {"method": "POST", "path": "/api/v1/sessions/<id>/chunks", "summary": "Ingest byte chunk(s) and adjudicate clinical tool frames"},
    {"method": "GET", "path": "/api/v1/sessions/<id>/orders", "summary": "Query committed orders, quarantines, and session checkpoint"},
    {"method": "POST", "path": "/api/v1/sessions/<id>/abort", "summary": "Abort an active session and quarantine pending frames"},
    {"method": "POST", "path": "/api/v1/sessions/<id>/resume", "summary": "Recover a crashed session from durable checkpoints and parser snapshots"},
    {"method": "POST", "path": "/api/v1/sessions/resume-all", "summary": "Recover every durable session after a service restart"},
    {"method": "POST", "path": "/api/v1/formulary/versions", "summary": "Publish or rollback formulary safety rule versions with optimistic locking"},
]


class TriageHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        engine: TriageStreamEngine,
    ) -> None:
        self.engine = engine
        super().__init__(server_address, TriageRequestHandler)


class TriageRequestHandler(BaseHTTPRequestHandler):
    server: TriageHttpServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path == "/healthz":
            active = self.server.engine.get_active_formulary()
            stats = self.server.engine.chunker.global_stats()
            self._send_json(
                200,
                {
                    "status": "ok",
                    "service": "triage-order-stream",
                    "active_formulary_version": active.version_num,
                    "active_formulary_label": active.version_label,
                    "chunker": stats,
                },
            )
            return

        if path == "/routes":
            self._send_json(200, {"service": "triage-order-stream", "routes": ROUTE_MANIFEST})
            return

        m_orders = _SESSION_ORDERS_RE.match(path)
        if m_orders:
            sid = m_orders.group(1)
            data = self.server.engine.get_session_orders(sid)
            if data is None:
                self._send_json(404, {"error": "ERR_SESSION_NOT_FOUND", "session_id": sid})
                return
            self._send_json(200, data)
            return

        self._send_json(404, {"error": "ERR_ROUTE_NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        body, err = self._read_json_body()
        if err is not None:
            self._send_json(400, {"error": "ERR_INVALID_JSON", "detail": err})
            return
        assert body is not None

        if path == "/api/v1/sessions":
            self._handle_create_session(body)
            return

        if path == "/api/v1/formulary/versions":
            self._handle_formulary_versions(body)
            return

        m_chunks = _SESSION_CHUNKS_RE.match(path)
        if m_chunks:
            self._handle_ingest_chunks(m_chunks.group(1), body)
            return

        m_abort = _SESSION_ABORT_RE.match(path)
        if m_abort:
            self._handle_abort_session(m_abort.group(1), body)
            return

        if path == "/api/v1/sessions/resume-all":
            self._send_json(200, self.server.engine.resume_all_sessions())
            return

        m_resume = _SESSION_RESUME_RE.match(path)
        if m_resume:
            descriptor = self.server.engine.resume_session(m_resume.group(1))
            if descriptor is None:
                self._send_json(
                    404,
                    {"error": "ERR_SESSION_NOT_FOUND", "session_id": m_resume.group(1)},
                )
                return
            self._send_json(200, descriptor)
            return

        self._send_json(404, {"error": "ERR_ROUTE_NOT_FOUND", "path": path})

    def _handle_create_session(self, body: dict[str, Any]) -> None:
        session_id = str(body.get("session_id", "")).strip()
        ward_bed = str(body.get("ward_bed", "ER-RESUS-01")).strip() or "ER-RESUS-01"
        try:
            weight = float(body.get("patient_weight_kg", 70.0))
        except (TypeError, ValueError):
            self._send_json(400, {"error": "ERR_INVALID_WEIGHT"})
            return
        if not session_id or weight <= 0:
            self._send_json(400, {"error": "ERR_INVALID_SESSION_REQUEST"})
            return
        try:
            created = self.server.engine.create_session(
                session_id=session_id,
                ward_bed=ward_bed,
                patient_weight_kg=weight,
            )
        except KeyError as exc:
            self._send_json(409, {"error": "ERR_SESSION_EXISTS", "detail": str(exc)})
            return
        except MemoryError as exc:
            self._send_json(429, {"error": "ERR_MAX_SESSIONS", "detail": str(exc)})
            return
        self._send_json(201, created)

    def _handle_ingest_chunks(self, session_id: str, body: dict[str, Any]) -> None:
        if "chunks" in body and isinstance(body["chunks"], list):
            results = []
            for item in body["chunks"]:
                raw_bytes, err = self._extract_payload_bytes(item)
                if err is not None:
                    self._send_json(400, {"error": "ERR_INVALID_CHUNK_PAYLOAD", "detail": err})
                    return
                try:
                    seq = int(item["seq"])
                except (KeyError, TypeError, ValueError):
                    self._send_json(400, {"error": "ERR_MISSING_SEQ"})
                    return
                is_eof = bool(item.get("is_eof", False))
                results.append(
                    self.server.engine.ingest_chunk(session_id, seq, raw_bytes, is_eof=is_eof)
                )
            self._send_json(200, {"session_id": session_id, "results": results})
            return

        raw_bytes, err = self._extract_payload_bytes(body)
        if err is not None:
            self._send_json(400, {"error": "ERR_INVALID_CHUNK_PAYLOAD", "detail": err})
            return
        try:
            seq = int(body["seq"])
        except (KeyError, TypeError, ValueError):
            self._send_json(400, {"error": "ERR_MISSING_SEQ"})
            return
        is_eof = bool(body.get("is_eof", False))
        res = self.server.engine.ingest_chunk(session_id, seq, raw_bytes, is_eof=is_eof)
        status_code = 404 if res.get("error_code") == "ERR_SESSION_NOT_FOUND" else 200
        self._send_json(status_code, res)

    def _handle_abort_session(self, session_id: str, body: dict[str, Any]) -> None:
        reason = str(body.get("reason", "operator cancelled")).strip() or "operator cancelled"
        try:
            res = self.server.engine.abort_session(session_id, reason=reason)
        except KeyError:
            self._send_json(404, {"error": "ERR_SESSION_NOT_FOUND", "session_id": session_id})
            return
        self._send_json(200, res)

    def _handle_formulary_versions(self, body: dict[str, Any]) -> None:
        action = str(body.get("action", "publish")).strip().lower()
        try:
            expected_ver = int(body["expected_version_num"])
        except (KeyError, TypeError, ValueError):
            self._send_json(400, {"error": "ERR_MISSING_EXPECTED_VERSION"})
            return

        try:
            if action == "rollback":
                target_ver = int(body["target_version_num"])
                res = self.server.engine.rollback_formulary_version(
                    expected_version_num=expected_ver,
                    target_version_num=target_ver,
                )
                self._send_json(201, res)
                return

            if action == "publish":
                label = str(body.get("version_label", "")).strip() or f"er-formulary-v{expected_ver + 1}"
                rules = body.get("high_risk_drugs") or body.get("rules")
                if not isinstance(rules, dict) or not rules:
                    self._send_json(400, {"error": "ERR_INVALID_FORMULARY_RULES"})
                    return
                res = self.server.engine.publish_formulary_version(
                    expected_version_num=expected_ver,
                    version_label=label,
                    rules_dict=rules,
                )
                self._send_json(201, res)
                return

            self._send_json(400, {"error": "ERR_UNSUPPORTED_ACTION", "action": action})
        except FormularyConflictError as exc:
            self._send_json(
                409,
                {
                    "error": exc.error_code.value,
                    "detail": str(exc),
                    "current_version": exc.current_version,
                },
            )
        except (KeyError, TypeError, ValueError) as exc:
            self._send_json(400, {"error": "ERR_INVALID_FORMULARY_REQUEST", "detail": str(exc)})

    def _read_json_body(self) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return None, "invalid Content-Length"
        if length == 0:
            return {}, None
        if length > 2 * 1024 * 1024:
            return None, "request body exceeds 2MB limit"
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, str(exc)
        if not isinstance(parsed, dict):
            return None, "JSON body must be an object"
        return parsed, None

    @staticmethod
    def _extract_payload_bytes(item: dict[str, Any]) -> tuple[bytes, Optional[str]]:
        if "payload_b64" in item and item["payload_b64"] is not None:
            try:
                return base64.b64decode(str(item["payload_b64"]).encode("ascii"), validate=True), None
            except Exception as exc:
                return b"", f"invalid base64 payload: {exc}"
        if "payload_text" in item and item["payload_text"] is not None:
            return str(item["payload_text"]).encode("utf-8"), None
        return b"", "expected 'payload_b64' or 'payload_text'"

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: Optional[Path | str] = None,
    config_path: Optional[Path | str] = None,
) -> TriageHttpServer:
    engine = TriageStreamEngine(data_dir=data_dir, config_path=config_path)
    return TriageHttpServer((host, port), engine)

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any, Optional

from .contracts import (
    DrugSafetyRule,
    FormularyConflictError,
    FormularyVersion,
    LedgerErrorCode,
    OrderCommitRecord,
    OrderCommitResult,
    QuarantineAuditRow,
    SessionCheckpoint,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_default_formulary_rules() -> dict[str, DrugSafetyRule]:
    raw = {
        "epinephrine": {
            "aliases": ["肾上腺素", "adrenaline", "epi"],
            "canonical_unit": "mg",
            "max_single_dose": 1.0,
            "max_cumulative_dose": 5.0,
            "max_dose_per_kg": 0.02,
            "forbidden_routes": ["intrathecal"],
            "allowed_routes": ["iv", "im", "io", "ett", "iv_infusion"],
        },
        "heparin": {
            "aliases": ["肝素", "普通肝素", "ufh"],
            "canonical_unit": "u",
            "max_single_dose": 10000.0,
            "max_cumulative_dose": 25000.0,
            "max_dose_per_kg": 100.0,
            "forbidden_routes": ["im", "intrathecal"],
            "allowed_routes": ["iv", "iv_infusion", "sc"],
        },
        "potassium_chloride": {
            "aliases": ["氯化钾", "kcl", "10%氯化钾"],
            "canonical_unit": "mmol",
            "max_single_dose": 20.0,
            "max_cumulative_dose": 60.0,
            "max_dose_per_kg": 0.5,
            "forbidden_routes": ["iv_push", "iv_bolus", "im"],
            "allowed_routes": ["iv_infusion", "po"],
        },
        "insulin": {
            "aliases": ["胰岛素", "普通胰岛素", "regular_insulin"],
            "canonical_unit": "u",
            "max_single_dose": 20.0,
            "max_cumulative_dose": 60.0,
            "max_dose_per_kg": 0.3,
            "forbidden_routes": ["intrathecal"],
            "allowed_routes": ["iv", "iv_infusion", "sc"],
        },
        "norepinephrine": {
            "aliases": ["去甲肾上腺素", "noradrenaline", "ne"],
            "canonical_unit": "mg",
            "max_single_dose": 4.0,
            "max_cumulative_dose": 16.0,
            "max_dose_per_kg": 0.08,
            "forbidden_routes": ["im", "sc", "iv_push"],
            "allowed_routes": ["iv_infusion", "central_iv"],
        },
    }
    return {k: DrugSafetyRule.from_dict(k, v) for k, v in raw.items()}


def _serialize_rules(rules: dict[str, DrugSafetyRule]) -> tuple[str, str]:
    ordered = {k: rules[k].to_dict() for k in sorted(rules)}
    blob = json.dumps(ordered, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]
    return blob, digest


def _deserialize_rules(blob: str) -> dict[str, DrugSafetyRule]:
    raw = json.loads(blob)
    return {k: DrugSafetyRule.from_dict(k, v) for k, v in raw.items()}


class WardLedgerService:
    """SQLite WAL ledger for formulary versions, checkpoints, and idempotent order commits."""

    def __init__(
        self,
        db_path: Path | str,
        initial_rules: Optional[dict[str, DrugSafetyRule]] = None,
        initial_label: str = "er-formulary-2026.1",
    ) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_db()
        self._ensure_initial_formulary(
            initial_rules or build_default_formulary_rules(),
            initial_label,
        )

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_db(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS formulary_versions (
                    version_num INTEGER PRIMARY KEY,
                    version_label TEXT NOT NULL,
                    is_active INTEGER NOT NULL,
                    rules_json TEXT NOT NULL,
                    checksum TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    rolled_back_from INTEGER
                );

                CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    ward_bed TEXT NOT NULL,
                    patient_weight_kg REAL NOT NULL,
                    formulary_version_num INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    last_seq INTEGER NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    codepoint_offset INTEGER NOT NULL,
                    extra_state_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS committed_orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    order_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    tool_name TEXT NOT NULL,
                    formulary_version_num INTEGER NOT NULL,
                    drug_key TEXT NOT NULL,
                    canonical_dose REAL NOT NULL,
                    canonical_unit TEXT NOT NULL,
                    route TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    committed_at TEXT NOT NULL,
                    UNIQUE(session_id, idempotency_key),
                    FOREIGN KEY(session_id) REFERENCES sessions(session_id)
                );

                CREATE TABLE IF NOT EXISTS quarantine_ledger (
                    quarantine_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    formulary_version_num INTEGER NOT NULL,
                    error_code TEXT NOT NULL,
                    disposition TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    excerpt TEXT NOT NULL,
                    codepoint_offset INTEGER NOT NULL,
                    recorded_at TEXT NOT NULL,
                    FOREIGN KEY(session_id) REFERENCES sessions(session_id)
                );

                CREATE TABLE IF NOT EXISTS chunk_receipts (
                    session_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    parser_snapshot_json TEXT NOT NULL,
                    accepted INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(session_id, seq),
                    FOREIGN KEY(session_id) REFERENCES sessions(session_id)
                );

                CREATE INDEX IF NOT EXISTS idx_committed_orders_session_drug
                    ON committed_orders(session_id, drug_key);
                CREATE INDEX IF NOT EXISTS idx_chunk_receipts_session_seq
                    ON chunk_receipts(session_id, seq);
                """
            )

    def _ensure_initial_formulary(
        self,
        rules: dict[str, DrugSafetyRule],
        label: str,
    ) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM formulary_versions"
            ).fetchone()
            if row and int(row["cnt"]) > 0:
                return
            blob, digest = _serialize_rules(rules)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO formulary_versions
                    (version_num, version_label, is_active, rules_json, checksum, created_at, rolled_back_from)
                    VALUES (1, ?, 1, ?, ?, ?, NULL)
                    """,
                    (label, blob, digest, _utc_now()),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_active_formulary(self) -> FormularyVersion:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM formulary_versions WHERE is_active = 1 ORDER BY version_num DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise FormularyConflictError(
                    LedgerErrorCode.ERR_VERSION_NOT_FOUND,
                    "no active formulary version found",
                )
            return self._row_to_formulary(row)

    def get_formulary_version(self, version_num: int) -> Optional[FormularyVersion]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM formulary_versions WHERE version_num = ?",
                (version_num,),
            ).fetchone()
            return self._row_to_formulary(row) if row else None

    def list_formulary_versions(self) -> list[FormularyVersion]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM formulary_versions ORDER BY version_num ASC"
            ).fetchall()
            return [self._row_to_formulary(r) for r in rows]

    def publish_formulary_version(
        self,
        expected_version_num: int,
        version_label: str,
        rules: dict[str, DrugSafetyRule],
    ) -> FormularyVersion:
        if not rules:
            raise FormularyConflictError(
                LedgerErrorCode.ERR_INVALID_FORMULARY,
                "formulary rules cannot be empty",
            )
        blob, digest = _serialize_rules(rules)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "SELECT version_num FROM formulary_versions WHERE is_active = 1 ORDER BY version_num DESC LIMIT 1"
                ).fetchone()
                cur_num = int(cur["version_num"]) if cur else 0
                if cur_num != expected_version_num:
                    self._conn.execute("ROLLBACK")
                    raise FormularyConflictError(
                        LedgerErrorCode.ERR_VERSION_CONFLICT,
                        f"expected active version {expected_version_num}, actual is {cur_num}",
                        current_version=cur_num,
                    )
                next_num = cur_num + 1
                self._conn.execute("UPDATE formulary_versions SET is_active = 0 WHERE is_active = 1")
                self._conn.execute(
                    """
                    INSERT INTO formulary_versions
                    (version_num, version_label, is_active, rules_json, checksum, created_at, rolled_back_from)
                    VALUES (?, ?, 1, ?, ?, ?, NULL)
                    """,
                    (next_num, version_label, blob, digest, _utc_now()),
                )
                self._conn.execute("COMMIT")
                row = self._conn.execute(
                    "SELECT * FROM formulary_versions WHERE version_num = ?",
                    (next_num,),
                ).fetchone()
                return self._row_to_formulary(row)
            except FormularyConflictError:
                raise
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def rollback_formulary_version(
        self,
        expected_version_num: int,
        target_version_num: int,
        label_suffix: str = "rollback",
    ) -> FormularyVersion:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "SELECT version_num FROM formulary_versions WHERE is_active = 1 ORDER BY version_num DESC LIMIT 1"
                ).fetchone()
                cur_num = int(cur["version_num"]) if cur else 0
                if cur_num != expected_version_num:
                    self._conn.execute("ROLLBACK")
                    raise FormularyConflictError(
                        LedgerErrorCode.ERR_VERSION_CONFLICT,
                        f"expected active version {expected_version_num}, actual is {cur_num}",
                        current_version=cur_num,
                    )
                target = self._conn.execute(
                    "SELECT * FROM formulary_versions WHERE version_num = ?",
                    (target_version_num,),
                ).fetchone()
                if target is None:
                    self._conn.execute("ROLLBACK")
                    raise FormularyConflictError(
                        LedgerErrorCode.ERR_VERSION_NOT_FOUND,
                        f"target formulary version {target_version_num} not found",
                        current_version=cur_num,
                    )
                next_num = cur_num + 1
                new_label = f"{target['version_label']}-{label_suffix}-to-v{target_version_num}"
                self._conn.execute("UPDATE formulary_versions SET is_active = 0 WHERE is_active = 1")
                self._conn.execute(
                    """
                    INSERT INTO formulary_versions
                    (version_num, version_label, is_active, rules_json, checksum, created_at, rolled_back_from)
                    VALUES (?, ?, 1, ?, ?, ?, ?)
                    """,
                    (
                        next_num,
                        new_label,
                        target["rules_json"],
                        target["checksum"],
                        _utc_now(),
                        cur_num,
                    ),
                )
                self._conn.execute("COMMIT")
                row = self._conn.execute(
                    "SELECT * FROM formulary_versions WHERE version_num = ?",
                    (next_num,),
                ).fetchone()
                return self._row_to_formulary(row)
            except FormularyConflictError:
                raise
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def create_session(
        self,
        session_id: str,
        ward_bed: str,
        patient_weight_kg: float,
        formulary_version_num: Optional[int] = None,
    ) -> SessionCheckpoint:
        with self._lock:
            active = self.get_active_formulary()
            ver = formulary_version_num if formulary_version_num is not None else active.version_num
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO sessions
                    (session_id, ward_bed, patient_weight_kg, formulary_version_num, status,
                     last_seq, byte_offset, codepoint_offset, extra_state_json, updated_at)
                    VALUES (?, ?, ?, ?, 'OPEN', -1, 0, 0, '{}', ?)
                    """,
                    (session_id, ward_bed, float(patient_weight_kg), int(ver), now),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return SessionCheckpoint(
                session_id=session_id,
                ward_bed=ward_bed,
                patient_weight_kg=float(patient_weight_kg),
                formulary_version_num=int(ver),
                status="OPEN",
                last_seq=-1,
                byte_offset=0,
                codepoint_offset=0,
                extra_state={},
                updated_at=now,
            )

    def update_session_checkpoint(
        self,
        session_id: str,
        status: str,
        last_seq: int,
        byte_offset: int,
        codepoint_offset: int,
        extra_state: Optional[dict[str, Any]] = None,
    ) -> SessionCheckpoint:
        now = _utc_now()
        extra_blob = json.dumps(extra_state or {}, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE sessions
                    SET status = ?, last_seq = ?, byte_offset = ?, codepoint_offset = ?,
                        extra_state_json = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (status, last_seq, byte_offset, codepoint_offset, extra_blob, now, session_id),
                )
                if cur.rowcount == 0:
                    self._conn.execute("ROLLBACK")
                    raise KeyError(f"{LedgerErrorCode.ERR_SESSION_NOT_FOUND.value}:{session_id}")
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            cp = self.get_session_checkpoint(session_id)
            assert cp is not None
            return cp

    def get_session_checkpoint(self, session_id: str) -> Optional[SessionCheckpoint]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                return None
            return SessionCheckpoint(
                session_id=row["session_id"],
                ward_bed=row["ward_bed"],
                patient_weight_kg=float(row["patient_weight_kg"]),
                formulary_version_num=int(row["formulary_version_num"]),
                status=row["status"],
                last_seq=int(row["last_seq"]),
                byte_offset=int(row["byte_offset"]),
                codepoint_offset=int(row["codepoint_offset"]),
                extra_state=json.loads(row["extra_state_json"]),
                updated_at=row["updated_at"],
            )

    def commit_order(
        self,
        session_id: str,
        order_id: str,
        idempotency_key: str,
        tool_name: str,
        formulary_version_num: int,
        drug_key: str,
        canonical_dose: float,
        canonical_unit: str,
        route: str,
        decision: str,
        payload: dict[str, Any],
        strict_version: bool = True,
    ) -> OrderCommitResult:
        payload_blob = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM committed_orders WHERE session_id = ? AND idempotency_key = ?",
                    (session_id, idempotency_key),
                ).fetchone()
                active_row = self._conn.execute(
                    "SELECT version_num FROM formulary_versions WHERE is_active = 1 ORDER BY version_num DESC LIMIT 1"
                ).fetchone()
                active_ver = int(active_row["version_num"]) if active_row else 0

                if existing is not None:
                    self._conn.execute("COMMIT")
                    return OrderCommitResult(
                        committed=True,
                        idempotent_replay=True,
                        error_code=LedgerErrorCode.NONE,
                        reason="idempotent replay matched existing order",
                        record=self._row_to_order(existing),
                        active_formulary_version=active_ver,
                    )

                if strict_version and formulary_version_num != active_ver:
                    self._conn.execute("ROLLBACK")
                    return OrderCommitResult(
                        committed=False,
                        idempotent_replay=False,
                        error_code=LedgerErrorCode.ERR_STALE_FORMULARY,
                        reason=(
                            f"order bound to formulary v{formulary_version_num}, "
                            f"active formulary is v{active_ver}"
                        ),
                        record=None,
                        active_formulary_version=active_ver,
                    )

                now = _utc_now()
                self._conn.execute(
                    """
                    INSERT INTO committed_orders
                    (order_id, session_id, idempotency_key, tool_name, formulary_version_num,
                     drug_key, canonical_dose, canonical_unit, route, decision, payload_json, committed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        session_id,
                        idempotency_key,
                        tool_name,
                        int(formulary_version_num),
                        drug_key,
                        float(canonical_dose),
                        canonical_unit,
                        route,
                        decision,
                        payload_blob,
                        now,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM committed_orders WHERE session_id = ? AND idempotency_key = ?",
                    (session_id, idempotency_key),
                ).fetchone()
                self._conn.execute("COMMIT")
                return OrderCommitResult(
                    committed=True,
                    idempotent_replay=False,
                    error_code=LedgerErrorCode.NONE,
                    reason="committed",
                    record=self._row_to_order(row),
                    active_formulary_version=active_ver,
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_cumulative_dose(self, session_id: str, drug_key: str) -> float:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COALESCE(SUM(canonical_dose), 0.0) AS total_dose
                FROM committed_orders
                WHERE session_id = ? AND drug_key = ?
                """,
                (session_id, drug_key),
            ).fetchone()
            return float(row["total_dose"]) if row else 0.0

    def list_session_orders(self, session_id: str) -> list[OrderCommitRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM committed_orders WHERE session_id = ? ORDER BY id ASC",
                (session_id,),
            ).fetchall()
            return [self._row_to_order(r) for r in rows]

    def record_quarantine(
        self,
        quarantine_id: str,
        session_id: str,
        formulary_version_num: int,
        error_code: str,
        disposition: str,
        reason: str,
        excerpt: str,
        codepoint_offset: int,
    ) -> QuarantineAuditRow:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO quarantine_ledger
                    (quarantine_id, session_id, formulary_version_num, error_code,
                     disposition, reason, excerpt, codepoint_offset, recorded_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        quarantine_id,
                        session_id,
                        int(formulary_version_num),
                        error_code,
                        disposition,
                        reason,
                        excerpt[:240],
                        int(codepoint_offset),
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return QuarantineAuditRow(
            quarantine_id=quarantine_id,
            session_id=session_id,
            formulary_version_num=int(formulary_version_num),
            error_code=error_code,
            disposition=disposition,
            reason=reason,
            excerpt=excerpt[:240],
            codepoint_offset=int(codepoint_offset),
            recorded_at=now,
        )

    def list_session_quarantines(self, session_id: str) -> list[QuarantineAuditRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM quarantine_ledger WHERE session_id = ? ORDER BY rowid ASC",
                (session_id,),
            ).fetchall()
            return [
                QuarantineAuditRow(
                    quarantine_id=r["quarantine_id"],
                    session_id=r["session_id"],
                    formulary_version_num=int(r["formulary_version_num"]),
                    error_code=r["error_code"],
                    disposition=r["disposition"],
                    reason=r["reason"],
                    excerpt=r["excerpt"],
                    codepoint_offset=int(r["codepoint_offset"]),
                    recorded_at=r["recorded_at"],
                )
                for r in rows
            ]

    def save_chunk_receipt(
        self,
        session_id: str,
        seq: int,
        payload_sha256: str,
        response: dict[str, Any],
        parser_snapshot: dict[str, Any],
        accepted: bool,
    ) -> None:
        """Persist the per-chunk adjudication response and parser snapshot atomically."""
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO chunk_receipts
                    (session_id, seq, payload_sha256, response_json, parser_snapshot_json,
                     accepted, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        session_id,
                        int(seq),
                        payload_sha256,
                        json.dumps(response, ensure_ascii=False, sort_keys=True),
                        json.dumps(parser_snapshot, ensure_ascii=False, sort_keys=True),
                        1 if accepted else 0,
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_chunk_receipt(self, session_id: str, seq: int) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM chunk_receipts WHERE session_id = ? AND seq = ?",
                (session_id, int(seq)),
            ).fetchone()
            if row is None:
                return None
            return {
                "session_id": row["session_id"],
                "seq": int(row["seq"]),
                "payload_sha256": row["payload_sha256"],
                "response": json.loads(row["response_json"]),
                "parser_snapshot": json.loads(row["parser_snapshot_json"]),
                "accepted": bool(row["accepted"]),
                "created_at": row["created_at"],
            }

    def get_latest_chunk_snapshot(self, session_id: str) -> Optional[dict[str, Any]]:
        """Return the most recent accepted chunk's parser snapshot for crash recovery."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT parser_snapshot_json, seq FROM chunk_receipts
                WHERE session_id = ? AND accepted = 1
                ORDER BY seq DESC LIMIT 1
                """,
                (session_id,),
            ).fetchone()
            if row is None:
                return None
            return {"seq": int(row["seq"]), "snapshot": json.loads(row["parser_snapshot_json"])}

    def count_accepted_chunks(self, session_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM chunk_receipts WHERE session_id = ? AND accepted = 1",
                (session_id,),
            ).fetchone()
            return int(row["cnt"]) if row else 0

    def list_persisted_sessions(self) -> list[SessionCheckpoint]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions ORDER BY session_id ASC"
            ).fetchall()
            return [
                SessionCheckpoint(
                    session_id=row["session_id"],
                    ward_bed=row["ward_bed"],
                    patient_weight_kg=float(row["patient_weight_kg"]),
                    formulary_version_num=int(row["formulary_version_num"]),
                    status=row["status"],
                    last_seq=int(row["last_seq"]),
                    byte_offset=int(row["byte_offset"]),
                    codepoint_offset=int(row["codepoint_offset"]),
                    extra_state=json.loads(row["extra_state_json"]),
                    updated_at=row["updated_at"],
                )
                for row in rows
            ]

    def get_cumulative_dose_map(self, session_id: str) -> dict[str, float]:
        """Load every per-drug cumulative total in one query (recovery fast path)."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT drug_key, COALESCE(SUM(canonical_dose), 0.0) AS total_dose
                FROM committed_orders
                WHERE session_id = ?
                GROUP BY drug_key
                """,
                (session_id,),
            ).fetchall()
            return {str(r["drug_key"]): float(r["total_dose"]) for r in rows}

    @staticmethod
    def _row_to_formulary(row: sqlite3.Row) -> FormularyVersion:
        return FormularyVersion(
            version_num=int(row["version_num"]),
            version_label=str(row["version_label"]),
            is_active=bool(row["is_active"]),
            rules=_deserialize_rules(row["rules_json"]),
            checksum=str(row["checksum"]),
            created_at=str(row["created_at"]),
            rolled_back_from=(
                int(row["rolled_back_from"]) if row["rolled_back_from"] is not None else None
            ),
        )

    @staticmethod
    def _row_to_order(row: sqlite3.Row) -> OrderCommitRecord:
        return OrderCommitRecord(
            order_id=str(row["order_id"]),
            session_id=str(row["session_id"]),
            idempotency_key=str(row["idempotency_key"]),
            tool_name=str(row["tool_name"]),
            formulary_version_num=int(row["formulary_version_num"]),
            drug_key=str(row["drug_key"]),
            canonical_dose=float(row["canonical_dose"]),
            canonical_unit=str(row["canonical_unit"]),
            route=str(row["route"]),
            decision=str(row["decision"]),
            payload_json=str(row["payload_json"]),
            committed_at=str(row["committed_at"]),
        )

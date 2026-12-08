from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import hashlib
import threading
from typing import Optional

from .contracts import (
    ChunkErrorCode,
    ChunkIngressDecision,
    ChunkIntakeConfig,
    ChunkReceipt,
    SessionBudgetSnapshot,
    SessionStreamState,
)


@dataclass
class _SessionSlot:
    session_id: str
    ward_bed: str
    state: SessionStreamState = SessionStreamState.OPEN
    expected_next_seq: int = 0
    accepted_chunks: int = 0
    duplicate_chunks: int = 0
    rejected_chunks: int = 0
    total_bytes: int = 0
    peak_chunk_bytes: int = 0
    recent_sizes: deque[int] = field(default_factory=deque)
    seen_hashes: dict[int, str] = field(default_factory=dict)


class AudioChunkerService:
    """Bounded multi-session byte chunk intake with sequence and memory governance."""

    def __init__(self, config: Optional[ChunkIntakeConfig] = None) -> None:
        self._config = config or ChunkIntakeConfig()
        self._config.validate()
        self._lock = threading.Lock()
        self._sessions: dict[str, _SessionSlot] = {}
        self._global_active_bytes: int = 0

    @property
    def config(self) -> ChunkIntakeConfig:
        return self._config

    def open_session(
        self,
        session_id: str,
        ward_bed: str = "ER-DEFAULT",
        initial_seq: int = 0,
    ) -> SessionBudgetSnapshot:
        if not session_id or not session_id.strip():
            raise ValueError("session_id must be non-empty")
        if initial_seq < 0:
            raise ValueError("initial_seq must be non-negative")
        with self._lock:
            if session_id in self._sessions:
                raise KeyError(f"{ChunkErrorCode.ERR_SESSION_EXISTS.value}:{session_id}")
            active_count = sum(
                1 for slot in self._sessions.values() if slot.state == SessionStreamState.OPEN
            )
            if active_count >= self._config.max_active_sessions:
                raise MemoryError(
                    f"{ChunkErrorCode.ERR_MAX_SESSIONS.value}:limit={self._config.max_active_sessions}"
                )
            slot = _SessionSlot(
                session_id=session_id,
                ward_bed=ward_bed,
                expected_next_seq=initial_seq,
                recent_sizes=deque(maxlen=self._config.window_history_size),
            )
            self._sessions[session_id] = slot
            return self._build_snapshot(slot)

    def restore_session(
        self,
        session_id: str,
        ward_bed: str,
        expected_next_seq: int,
        state: SessionStreamState,
        total_bytes: int,
        accepted_chunks: int,
    ) -> SessionBudgetSnapshot:
        """Rebuild an intake slot from durable checkpoint state after a process crash."""
        if expected_next_seq < 0:
            raise ValueError("expected_next_seq must be non-negative")
        with self._lock:
            existing = self._sessions.get(session_id)
            if existing is not None:
                return self._build_snapshot(existing)
            slot = _SessionSlot(
                session_id=session_id,
                ward_bed=ward_bed,
                state=state,
                expected_next_seq=int(expected_next_seq),
                accepted_chunks=int(accepted_chunks),
                total_bytes=int(total_bytes),
                recent_sizes=deque(maxlen=self._config.window_history_size),
            )
            self._sessions[session_id] = slot
            if slot.state == SessionStreamState.OPEN:
                self._global_active_bytes += slot.total_bytes
            return self._build_snapshot(slot)

    def ingest_chunk(
        self,
        session_id: str,
        seq: int,
        payload: bytes,
        is_eof: bool = False,
    ) -> ChunkReceipt:
        if not isinstance(payload, (bytes, bytearray)):
            raise TypeError("payload must be bytes")
        raw = bytes(payload)
        chunk_len = len(raw)

        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                return ChunkReceipt(
                    session_id=session_id,
                    seq=seq,
                    decision=ChunkIngressDecision.REJECTED,
                    error_code=ChunkErrorCode.ERR_SESSION_NOT_FOUND,
                    reason=f"unknown session '{session_id}'",
                    byte_length=chunk_len,
                    session_total_bytes=0,
                    global_active_bytes=self._global_active_bytes,
                    expected_next_seq=0,
                    is_eof=is_eof,
                )

            if seq < 0:
                slot.rejected_chunks += 1
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_SEQ_NEGATIVE,
                    f"negative sequence number {seq}",
                    chunk_len,
                    is_eof,
                )

            if slot.state != SessionStreamState.OPEN:
                if seq < slot.expected_next_seq:
                    slot.duplicate_chunks += 1
                    return ChunkReceipt(
                        session_id=session_id,
                        seq=seq,
                        decision=ChunkIngressDecision.DUPLICATE_IGNORED,
                        error_code=ChunkErrorCode.ERR_SEQ_DUPLICATE,
                        reason=f"duplicate seq {seq} on closed session ({slot.state.value})",
                        byte_length=chunk_len,
                        session_total_bytes=slot.total_bytes,
                        global_active_bytes=self._global_active_bytes,
                        expected_next_seq=slot.expected_next_seq,
                        is_eof=is_eof,
                    )
                slot.rejected_chunks += 1
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_SESSION_CLOSED,
                    f"session state is {slot.state.value}",
                    chunk_len,
                    is_eof,
                )

            if seq < slot.expected_next_seq:
                slot.duplicate_chunks += 1
                digest = hashlib.sha256(raw).hexdigest()[:16]
                prev_digest = slot.seen_hashes.get(seq)
                note = "idempotent duplicate replay"
                if prev_digest is not None and prev_digest != digest:
                    note = "duplicate seq with divergent payload ignored"
                return ChunkReceipt(
                    session_id=session_id,
                    seq=seq,
                    decision=ChunkIngressDecision.DUPLICATE_IGNORED,
                    error_code=ChunkErrorCode.ERR_SEQ_DUPLICATE,
                    reason=note,
                    byte_length=chunk_len,
                    session_total_bytes=slot.total_bytes,
                    global_active_bytes=self._global_active_bytes,
                    expected_next_seq=slot.expected_next_seq,
                    is_eof=is_eof,
                )

            if seq > slot.expected_next_seq:
                slot.rejected_chunks += 1
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_SEQ_OUT_OF_ORDER,
                    f"expected seq {slot.expected_next_seq}, got {seq}",
                    chunk_len,
                    is_eof,
                )

            if chunk_len > self._config.max_chunk_bytes:
                slot.rejected_chunks += 1
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_CHUNK_BUDGET,
                    f"chunk length {chunk_len} exceeds max_chunk_bytes {self._config.max_chunk_bytes}",
                    chunk_len,
                    is_eof,
                )

            if slot.total_bytes + chunk_len > self._config.max_session_bytes:
                slot.rejected_chunks += 1
                slot.state = SessionStreamState.EXHAUSTED
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_SESSION_BUDGET,
                    f"session bytes {slot.total_bytes + chunk_len} exceed max_session_bytes {self._config.max_session_bytes}",
                    chunk_len,
                    is_eof,
                )

            if self._global_active_bytes + chunk_len > self._config.max_global_bytes:
                slot.rejected_chunks += 1
                return self._reject(
                    slot,
                    seq,
                    ChunkErrorCode.ERR_GLOBAL_BUDGET,
                    f"global active bytes {self._global_active_bytes + chunk_len} exceed max_global_bytes {self._config.max_global_bytes}",
                    chunk_len,
                    is_eof,
                )

            slot.total_bytes += chunk_len
            self._global_active_bytes += chunk_len
            slot.accepted_chunks += 1
            slot.expected_next_seq = seq + 1
            if chunk_len > slot.peak_chunk_bytes:
                slot.peak_chunk_bytes = chunk_len
            slot.recent_sizes.append(chunk_len)
            slot.seen_hashes[seq] = hashlib.sha256(raw).hexdigest()[:16]
            if len(slot.seen_hashes) > self._config.window_history_size * 4:
                oldest = min(slot.seen_hashes)
                del slot.seen_hashes[oldest]

            if is_eof:
                slot.state = SessionStreamState.COMPLETED
                self._release_slot_bytes(slot)

            return ChunkReceipt(
                session_id=session_id,
                seq=seq,
                decision=ChunkIngressDecision.ACCEPTED,
                error_code=ChunkErrorCode.NONE,
                reason="accepted",
                byte_length=chunk_len,
                session_total_bytes=slot.total_bytes,
                global_active_bytes=self._global_active_bytes,
                expected_next_seq=slot.expected_next_seq,
                is_eof=is_eof,
                payload=raw,
            )

    def cancel_session(self, session_id: str) -> SessionBudgetSnapshot:
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise KeyError(f"{ChunkErrorCode.ERR_SESSION_NOT_FOUND.value}:{session_id}")
            if slot.state == SessionStreamState.OPEN:
                self._release_slot_bytes(slot)
            slot.state = SessionStreamState.CANCELLED
            return self._build_snapshot(slot)

    def close_and_release(self, session_id: str) -> SessionBudgetSnapshot:
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise KeyError(f"{ChunkErrorCode.ERR_SESSION_NOT_FOUND.value}:{session_id}")
            if slot.state == SessionStreamState.OPEN:
                self._release_slot_bytes(slot)
                slot.state = SessionStreamState.COMPLETED
            return self._build_snapshot(slot)

    def get_snapshot(self, session_id: str) -> SessionBudgetSnapshot:
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise KeyError(f"{ChunkErrorCode.ERR_SESSION_NOT_FOUND.value}:{session_id}")
            return self._build_snapshot(slot)

    def global_stats(self) -> dict[str, int]:
        with self._lock:
            open_count = sum(1 for s in self._sessions.values() if s.state == SessionStreamState.OPEN)
            return {
                "total_sessions": len(self._sessions),
                "open_sessions": open_count,
                "global_active_bytes": self._global_active_bytes,
                "max_global_bytes": self._config.max_global_bytes,
            }

    def _release_slot_bytes(self, slot: _SessionSlot) -> None:
        self._global_active_bytes = max(0, self._global_active_bytes - slot.total_bytes)

    def _reject(
        self,
        slot: _SessionSlot,
        seq: int,
        code: ChunkErrorCode,
        reason: str,
        chunk_len: int,
        is_eof: bool,
    ) -> ChunkReceipt:
        return ChunkReceipt(
            session_id=slot.session_id,
            seq=seq,
            decision=ChunkIngressDecision.REJECTED,
            error_code=code,
            reason=reason,
            byte_length=chunk_len,
            session_total_bytes=slot.total_bytes,
            global_active_bytes=self._global_active_bytes,
            expected_next_seq=slot.expected_next_seq,
            is_eof=is_eof,
        )

    def _build_snapshot(self, slot: _SessionSlot) -> SessionBudgetSnapshot:
        return SessionBudgetSnapshot(
            session_id=slot.session_id,
            ward_bed=slot.ward_bed,
            state=slot.state,
            expected_next_seq=slot.expected_next_seq,
            accepted_chunks=slot.accepted_chunks,
            duplicate_chunks=slot.duplicate_chunks,
            rejected_chunks=slot.rejected_chunks,
            total_bytes=slot.total_bytes,
            remaining_session_bytes=max(0, self._config.max_session_bytes - slot.total_bytes),
            recent_chunk_sizes=list(slot.recent_sizes),
            peak_chunk_bytes=slot.peak_chunk_bytes,
        )

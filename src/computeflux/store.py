"""SQLite WAL Experiment Registry for ComputeFlux ML DAGs & SHA-256 audit chain."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any

from computeflux.models import ArgoMlPipelineSummary, utc_now_iso


class ComputeFluxStore:
    """Persistent MLflow-style Experiment Registry & SHA-256 audit store."""

    def __init__(self, db_path: str = "data/computeflux.db") -> None:
        self.db_path = db_path
        self._mem_conn: sqlite3.Connection | None = None
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        if self.db_path == ":memory:":
            if self._mem_conn is None:
                self._mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
                self._mem_conn.row_factory = sqlite3.Row
            return self._mem_conn
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _close(self, conn: sqlite3.Connection) -> None:
        if self.db_path != ":memory:":
            conn.close()

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    dataset_sha256 TEXT NOT NULL,
                    champion_model TEXT,
                    champion_heldout_f1 REAL NOT NULL,
                    summary_json TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS audit_events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ref_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    event_hash TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            conn.commit()
        finally:
            self._close(conn)

    def reset(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                DELETE FROM pipeline_runs;
                DELETE FROM audit_events;
                """
            )
            conn.commit()
        finally:
            self._close(conn)

    def get_run(self, run_id: str) -> ArgoMlPipelineSummary | None:
        conn = self._connect()
        try:
            r = conn.execute(
                "SELECT summary_json FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return ArgoMlPipelineSummary.model_validate_json(r["summary_json"]) if r else None
        finally:
            self._close(conn)

    def save_run(self, summary: ArgoMlPipelineSummary) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO pipeline_runs (
                    run_id, dataset_sha256, champion_model,
                    champion_heldout_f1, summary_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    summary_json=excluded.summary_json,
                    recorded_at=excluded.recorded_at
                """,
                (
                    summary.run_id,
                    summary.dataset_sha256,
                    summary.champion_model,
                    summary.champion_heldout_f1,
                    summary.model_dump_json(),
                    utc_now_iso(),
                ),
            )
            conn.commit()
        finally:
            self._close(conn)

    def list_runs(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT * FROM pipeline_runs ORDER BY recorded_at DESC").fetchall()
            return [dict(r) for r in rows]
        finally:
            self._close(conn)

    def append_audit_event(
        self, ref_id: str, event_type: str, actor: str, payload: dict[str, Any]
    ) -> str:
        conn = self._connect()
        try:
            last = conn.execute(
                "SELECT event_hash FROM audit_events ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            prev_hash = last["event_hash"] if last else "GENESIS_0000000000"
            created_at = utc_now_iso()
            payload_json = json.dumps(payload, sort_keys=True)
            raw = f"{prev_hash}|{ref_id}|{event_type}|{actor}|{payload_json}|{created_at}"
            event_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
            conn.execute(
                """
                INSERT INTO audit_events (
                    ref_id, event_type, actor, payload_json, prev_hash, event_hash, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (ref_id, event_type, actor, payload_json, prev_hash, event_hash, created_at),
            )
            conn.commit()
            return event_hash
        finally:
            self._close(conn)

    def verify_audit_chain(self) -> bool:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT * FROM audit_events ORDER BY seq ASC").fetchall()
            expected_prev = "GENESIS_0000000000"
            for r in rows:
                if r["prev_hash"] != expected_prev:
                    return False
                raw = (
                    f"{r['prev_hash']}|{r['ref_id']}|{r['event_type']}|"
                    f"{r['actor']}|{r['payload_json']}|{r['created_at']}"
                )
                if hashlib.sha256(raw.encode("utf-8")).hexdigest() != r["event_hash"]:
                    return False
                expected_prev = r["event_hash"]
            return True
        finally:
            self._close(conn)

    def list_audit_events(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM audit_events ORDER BY seq DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            self._close(conn)

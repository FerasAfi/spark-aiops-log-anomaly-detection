"""Hot SQLite storage shared between the Spark streaming sink and Streamlit UI.

Uses WAL mode so the streaming job can continuously upsert windowed metrics
and triaged incidents while the dashboard reads them concurrently.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _connect(db_path: str) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db(db_path: str) -> None:
    """Create schema tables if they do not already exist."""
    with _connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS window_metrics (
                service TEXT NOT NULL,
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                total_events INTEGER NOT NULL,
                error_count INTEGER NOT NULL,
                error_rate REAL NOT NULL,
                avg_latency_ms REAL NOT NULL,
                p95_latency_ms REAL NOT NULL,
                unique_templates INTEGER NOT NULL,
                anomaly_score REAL NOT NULL,
                is_anomaly INTEGER NOT NULL,
                ground_truth_error_count INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (service, window_start, window_end)
            );

            CREATE TABLE IF NOT EXISTS incidents (
                incident_id TEXT PRIMARY KEY,
                service TEXT NOT NULL,
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                severity TEXT NOT NULL,
                anomaly_score REAL NOT NULL,
                error_rate REAL NOT NULL,
                p95_latency_ms REAL NOT NULL,
                total_events INTEGER NOT NULL,
                error_count INTEGER NOT NULL,
                provider TEXT NOT NULL,
                root_cause TEXT NOT NULL,
                impact TEXT NOT NULL,
                recommended_actions_json TEXT NOT NULL,
                confidence REAL NOT NULL,
                reasoning TEXT NOT NULL,
                top_templates_json TEXT NOT NULL,
                sample_trace_ids_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_metrics_window_end ON window_metrics(window_end DESC);
            CREATE INDEX IF NOT EXISTS idx_incidents_created_at ON incidents(created_at DESC);
            """
        )


def upsert_window_metric(db_path: str, row: dict[str, Any]) -> None:
    """Insert or update a per-service sliding window metric row."""
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO window_metrics (
                service, window_start, window_end, total_events, error_count,
                error_rate, avg_latency_ms, p95_latency_ms, unique_templates,
                anomaly_score, is_anomaly, ground_truth_error_count, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(service, window_start, window_end) DO UPDATE SET
                total_events = excluded.total_events,
                error_count = excluded.error_count,
                error_rate = excluded.error_rate,
                avg_latency_ms = excluded.avg_latency_ms,
                p95_latency_ms = excluded.p95_latency_ms,
                unique_templates = excluded.unique_templates,
                anomaly_score = excluded.anomaly_score,
                is_anomaly = excluded.is_anomaly,
                ground_truth_error_count = excluded.ground_truth_error_count,
                updated_at = excluded.updated_at
            """,
            (
                row["service"],
                row["window_start"],
                row["window_end"],
                int(row["total_events"]),
                int(row["error_count"]),
                float(row["error_rate"]),
                float(row["avg_latency_ms"]),
                float(row["p95_latency_ms"]),
                int(row["unique_templates"]),
                float(row["anomaly_score"]),
                int(bool(row["is_anomaly"])),
                int(row.get("ground_truth_error_count", 0)),
                now,
            ),
        )


def upsert_incident(db_path: str, incident: dict[str, Any]) -> None:
    """Insert or update a triaged incident card."""
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO incidents (
                incident_id, service, window_start, window_end, severity,
                anomaly_score, error_rate, p95_latency_ms, total_events, error_count,
                provider, root_cause, impact, recommended_actions_json, confidence,
                reasoning, top_templates_json, sample_trace_ids_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(incident_id) DO UPDATE SET
                severity = excluded.severity,
                anomaly_score = excluded.anomaly_score,
                error_rate = excluded.error_rate,
                p95_latency_ms = excluded.p95_latency_ms,
                total_events = excluded.total_events,
                error_count = excluded.error_count,
                provider = excluded.provider,
                root_cause = excluded.root_cause,
                impact = excluded.impact,
                recommended_actions_json = excluded.recommended_actions_json,
                confidence = excluded.confidence,
                reasoning = excluded.reasoning,
                top_templates_json = excluded.top_templates_json,
                sample_trace_ids_json = excluded.sample_trace_ids_json
            """,
            (
                incident["incident_id"],
                incident["service"],
                incident["window_start"],
                incident["window_end"],
                incident["severity"],
                float(incident["anomaly_score"]),
                float(incident["error_rate"]),
                float(incident["p95_latency_ms"]),
                int(incident["total_events"]),
                int(incident["error_count"]),
                incident["provider"],
                incident["root_cause"],
                incident["impact"],
                json.dumps(incident["recommended_actions"]),
                float(incident["confidence"]),
                incident["reasoning"],
                json.dumps(incident["top_templates"]),
                json.dumps(incident["sample_trace_ids"]),
                incident.get("created_at", now),
            ),
        )


def save_batch_results(
    db_path: str,
    metric_rows: list[dict[str, Any]],
    incident_rows: list[dict[str, Any]],
) -> None:
    """Persist an entire Spark micro-batch in a single SQLite transaction.

    Avoids opening/committing dozens of connections per batch (dramatically
    faster on Docker bind mounts).
    """
    if not metric_rows and not incident_rows:
        return
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    with _connect(db_path) as conn:
        if metric_rows:
            conn.executemany(
                """
                INSERT INTO window_metrics (
                    service, window_start, window_end, total_events, error_count,
                    error_rate, avg_latency_ms, p95_latency_ms, unique_templates,
                    anomaly_score, is_anomaly, ground_truth_error_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(service, window_start, window_end) DO UPDATE SET
                    total_events = excluded.total_events,
                    error_count = excluded.error_count,
                    error_rate = excluded.error_rate,
                    avg_latency_ms = excluded.avg_latency_ms,
                    p95_latency_ms = excluded.p95_latency_ms,
                    unique_templates = excluded.unique_templates,
                    anomaly_score = excluded.anomaly_score,
                    is_anomaly = excluded.is_anomaly,
                    ground_truth_error_count = excluded.ground_truth_error_count,
                    updated_at = excluded.updated_at
                """,
                [
                    (
                        row["service"],
                        row["window_start"],
                        row["window_end"],
                        int(row["total_events"]),
                        int(row["error_count"]),
                        float(row["error_rate"]),
                        float(row["avg_latency_ms"]),
                        float(row["p95_latency_ms"]),
                        int(row["unique_templates"]),
                        float(row["anomaly_score"]),
                        int(bool(row["is_anomaly"])),
                        int(row.get("ground_truth_error_count", 0)),
                        now,
                    )
                    for row in metric_rows
                ],
            )
        if incident_rows:
            conn.executemany(
                """
                INSERT INTO incidents (
                    incident_id, service, window_start, window_end, severity,
                    anomaly_score, error_rate, p95_latency_ms, total_events, error_count,
                    provider, root_cause, impact, recommended_actions_json, confidence,
                    reasoning, top_templates_json, sample_trace_ids_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(incident_id) DO UPDATE SET
                    severity = excluded.severity,
                    anomaly_score = excluded.anomaly_score,
                    error_rate = excluded.error_rate,
                    p95_latency_ms = excluded.p95_latency_ms,
                    total_events = excluded.total_events,
                    error_count = excluded.error_count,
                    provider = excluded.provider,
                    root_cause = excluded.root_cause,
                    impact = excluded.impact,
                    recommended_actions_json = excluded.recommended_actions_json,
                    confidence = excluded.confidence,
                    reasoning = excluded.reasoning,
                    top_templates_json = excluded.top_templates_json,
                    sample_trace_ids_json = excluded.sample_trace_ids_json
                """,
                [
                    (
                        inc["incident_id"],
                        inc["service"],
                        inc["window_start"],
                        inc["window_end"],
                        inc["severity"],
                        float(inc["anomaly_score"]),
                        float(inc["error_rate"]),
                        float(inc["p95_latency_ms"]),
                        int(inc["total_events"]),
                        int(inc["error_count"]),
                        inc["provider"],
                        inc["root_cause"],
                        inc["impact"],
                        json.dumps(inc["recommended_actions"]),
                        float(inc["confidence"]),
                        inc["reasoning"],
                        json.dumps(inc["top_templates"]),
                        json.dumps(inc["sample_trace_ids"]),
                        inc.get("created_at", now),
                    )
                    for inc in incident_rows
                ],
            )


def fetch_recent_metrics(db_path: str, limit: int = 500) -> list[dict[str, Any]]:
    path = Path(db_path)
    if not path.exists():
        return []
    with _connect(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM window_metrics ORDER BY window_end DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [dict(r) for r in rows]


def fetch_recent_incidents(db_path: str, limit: int = 100) -> list[dict[str, Any]]:
    path = Path(db_path)
    if not path.exists():
        return []
    with _connect(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM incidents ORDER BY created_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
    results = []
    for r in rows:
        item = dict(r)
        item["recommended_actions"] = json.loads(item.pop("recommended_actions_json", "[]"))
        item["top_templates"] = json.loads(item.pop("top_templates_json", "[]"))
        item["sample_trace_ids"] = json.loads(item.pop("sample_trace_ids_json", "[]"))
        results.append(item)
    return results

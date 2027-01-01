"""End-to-end unit smoke test (no JVM/Kafka required)."""

import random
from pathlib import Path

from producer.bgl_replay import replay_bgl
from producer.synthetic_producer import generate_event
from src.anomaly import StreamingAnomalyDetector
from src.llm_triage import LLMTriageClient
from src.storage import fetch_recent_incidents, fetch_recent_metrics, init_db
from src.streaming_job import process_window_records


def test_process_window_records_writes_metrics_and_incidents(tmp_path: Path):
    db_path = str(tmp_path / "aiops.db")
    init_db(db_path)

    detector = StreamingAnomalyDetector(error_rate_threshold=0.15, use_isolation_forest=False)
    triage_client = LLMTriageClient(provider="mock", cooldown_seconds=0)

    records = [
        {
            "service": "api-gateway",
            "window_start": "2026-12-27T21:00:00Z",
            "window_end": "2026-12-27T21:01:00Z",
            "total_events": 30,
            "error_count": 0,
            "avg_latency_ms": 40.0,
            "p95_latency_ms": 95.0,
            "error_messages": [],
            "error_traces": [],
            "ground_truth_error_count": 0,
        },
        {
            "service": "orders-db-proxy",
            "window_start": "2026-12-27T21:00:00Z",
            "window_end": "2026-12-27T21:01:00Z",
            "total_events": 25,
            "error_count": 15,
            "avg_latency_ms": 4500.0,
            "p95_latency_ms": 5300.0,
            "error_messages": [
                "Connection pool exhausted (active=50/50) waiting for postgres://orders-db:5432"
            ] * 15,
            "error_traces": ["tr-abc", "tr-def"],
            "ground_truth_error_count": 15,
        },
    ]

    incidents = process_window_records(records, detector, triage_client, db_path)
    assert len(incidents) == 1
    assert incidents[0]["service"] == "orders-db-proxy"
    assert incidents[0]["severity"] == "CRITICAL"

    stored_metrics = fetch_recent_metrics(db_path)
    stored_incidents = fetch_recent_incidents(db_path)
    assert len(stored_metrics) == 2
    assert len(stored_incidents) == 1
    assert len(stored_incidents[0]["top_templates"]) == 1


def test_overlapping_windows_collapse_into_one_incident(tmp_path: Path):
    db_path = str(tmp_path / "dedup.db")
    init_db(db_path)
    detector = StreamingAnomalyDetector(error_rate_threshold=0.15, use_isolation_forest=False)
    triage_client = LLMTriageClient(provider="mock", cooldown_seconds=0)
    active: dict[str, tuple[float, str]] = {}

    records = [
        {
            "service": "orders-db-proxy",
            "window_start": f"2026-12-27T21:00:{i:02d}Z",
            "window_end": f"2026-12-27T21:01:{i:02d}Z",
            "total_events": 25,
            "error_count": 15,
            "avg_latency_ms": 4500.0,
            "p95_latency_ms": 5300.0,
            "error_messages": ["Connection pool exhausted waiting for postgres://orders-db:5432"] * 15,
            "error_traces": ["tr-1"],
            "ground_truth_error_count": 15,
        }
        for i in (0, 10, 20)
    ]

    incidents = process_window_records(
        records,
        detector,
        triage_client,
        db_path,
        active_incidents=active,
        incident_cooldown_seconds=45,
    )
    assert len(incidents) == 1
    assert len(fetch_recent_incidents(db_path)) == 1


def test_synthetic_generator_and_bgl_file_replay(tmp_path: Path):
    rng = random.Random(123)
    evt = generate_event(rng, active_fault="auth_outage", fault_probability=1.0)
    assert evt.service in ("auth-service", "api-gateway")
    assert evt.ground_truth_alert == "auth_outage"

    sample_bgl = Path(__file__).resolve().parent.parent / "data" / "sample_bgl.log"
    out_dir = tmp_path / "incoming"
    count = replay_bgl(
        input_file=str(sample_bgl),
        mode="file",
        rate_per_sec=0,
        bootstrap_servers="localhost:9092",
        topic="logs.raw",
        output_dir=str(out_dir),
    )
    assert count == 12
    files = list(out_dir.glob("*.jsonl"))
    assert len(files) == 1

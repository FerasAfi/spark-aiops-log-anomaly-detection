"""Tests for AI triage engine (mock mode, JSON extraction, cooldown)."""

from src.anomaly import AnomalyResult, WindowMetrics
from src.llm_triage import LLMTriageClient, _extract_json_object, build_triage_prompt, mock_triage


def _sample_incident():
    metrics = WindowMetrics(
        service="orders-db-proxy",
        window_start="2026-12-27T21:00:00Z",
        window_end="2026-12-27T21:01:00Z",
        total_events=30,
        error_count=18,
        error_rate=0.6,
        avg_latency_ms=4100.0,
        p95_latency_ms=5400.0,
        unique_templates=2,
        top_templates=[
            {"template": "Connection pool exhausted (active=<NUM>/<NUM>) waiting for <URI>", "count": 12},
            {"template": "Deadlock detected while updating table=orders order=<ID>", "count": 6},
        ],
        sample_trace_ids=["trace-1", "trace-2"],
    )
    anomaly = AnomalyResult(
        is_anomaly=True,
        score=0.92,
        reasons=["Error rate 60.0% >= threshold 15.0%"],
        severity_hint="CRITICAL",
    )
    return metrics, anomaly


def test_mock_triage_recognizes_db_pool_pattern():
    metrics, anomaly = _sample_incident()
    report = mock_triage(metrics, anomaly)
    assert report.provider == "mock"
    assert report.severity == "CRITICAL"
    assert "connection pool" in report.root_cause.lower()
    assert len(report.recommended_actions) == 3


def test_prompt_excludes_ground_truth():
    metrics, anomaly = _sample_incident()
    metrics.ground_truth_error_count = 999
    prompt = build_triage_prompt(metrics, anomaly)
    assert "ground_truth" not in prompt
    assert "orders-db-proxy" in prompt


def test_extract_json_object_handles_markdown_fence():
    raw = '```json\n{"severity": "HIGH", "root_cause": "DB down"}\n```'
    parsed = _extract_json_object(raw)
    assert parsed["severity"] == "HIGH"


def test_client_fallback_when_api_key_missing():
    metrics, anomaly = _sample_incident()
    client = LLMTriageClient(provider="gemini", api_key="", cooldown_seconds=0)
    report = client.triage(metrics, anomaly)
    assert report.provider == "mock"
    assert "fallback" in report.reasoning.lower()

"""Tests for streaming anomaly detection and classification metrics."""

from src.anomaly import StreamingAnomalyDetector, WindowMetrics, compute_classification_metrics


def _make_metrics(
    service: str = "checkout-api",
    total: int = 40,
    errors: int = 0,
    p95: float = 120.0,
    window_end: str = "2026-12-27T21:00:10Z",
) -> WindowMetrics:
    return WindowMetrics(
        service=service,
        window_start="2026-12-27T20:59:10Z",
        window_end=window_end,
        total_events=total,
        error_count=errors,
        error_rate=(errors / total) if total else 0.0,
        avg_latency_ms=p95 * 0.6,
        p95_latency_ms=p95,
        unique_templates=1 if errors else 0,
    )


def test_healthy_baseline_not_flagged():
    det = StreamingAnomalyDetector(use_isolation_forest=False)
    for i in range(10):
        res = det.evaluate(_make_metrics(errors=0, p95=150.0, window_end=f"2026-12-27T21:00:{i:02d}Z"))
        assert not res.is_anomaly


def test_error_rate_spike_flagged():
    det = StreamingAnomalyDetector(error_rate_threshold=0.15, use_isolation_forest=False)
    res = det.evaluate(_make_metrics(total=20, errors=12, p95=5200.0))
    assert res.is_anomaly
    assert res.severity_hint in ("HIGH", "CRITICAL")
    assert len(res.reasons) >= 1


def test_min_events_guardrail():
    det = StreamingAnomalyDetector(min_events=5, use_isolation_forest=False)
    res = det.evaluate(_make_metrics(total=2, errors=2, p95=9000.0))
    assert not res.is_anomaly


def test_classification_metrics():
    metrics = compute_classification_metrics(
        y_true=[True, True, False, False],
        y_pred=[True, False, False, True],
    )
    assert metrics["tp"] == 1
    assert metrics["fp"] == 1
    assert metrics["fn"] == 1
    assert metrics["tn"] == 1
    assert metrics["f1"] == 0.5


def test_latency_only_spike_capped_below_high():
    det = StreamingAnomalyDetector(error_rate_threshold=0.15, latency_p95_threshold_ms=1500.0, use_isolation_forest=False)
    for i in range(6):
        det.evaluate(_make_metrics(errors=0, p95=200.0, window_end=f"2026-12-27T21:00:{i:02d}Z"))
    res = det.evaluate(_make_metrics(errors=0, p95=1800.0, window_end="2026-12-27T21:01:00Z"))
    assert res.is_anomaly
    assert res.severity_hint == "MEDIUM"

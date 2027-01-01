"""Streaming per-service anomaly detection and evaluation utilities.

Combines three complementary signals without touching `ground_truth_alert`:
  1. SLO threshold checks (error_rate, p95_latency_ms)
  2. Online rolling z-score per service (catches sudden spikes over baseline)
  3. Optional scikit-learn IsolationForest over historical service windows
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Optional


@dataclass
class WindowMetrics:
    service: str
    window_start: str
    window_end: str
    total_events: int
    error_count: int
    error_rate: float
    avg_latency_ms: float
    p95_latency_ms: float
    unique_templates: int
    top_templates: list[dict[str, object]] = field(default_factory=list)
    sample_trace_ids: list[str] = field(default_factory=list)
    ground_truth_error_count: int = 0


@dataclass
class AnomalyResult:
    is_anomaly: bool
    score: float
    reasons: list[str]
    severity_hint: str  # INFO | LOW | MEDIUM | HIGH | CRITICAL


class StreamingAnomalyDetector:
    """Stateful per-service anomaly detector updated once per micro-batch window."""

    def __init__(
        self,
        error_rate_threshold: float = 0.15,
        latency_p95_threshold_ms: float = 1500.0,
        min_events: int = 5,
        zscore_threshold: float = 3.0,
        history_size: int = 60,
        use_isolation_forest: bool = True,
    ) -> None:
        self.error_rate_threshold = error_rate_threshold
        self.latency_p95_threshold_ms = latency_p95_threshold_ms
        self.min_events = min_events
        self.zscore_threshold = zscore_threshold
        self.history_size = history_size
        self.use_isolation_forest = use_isolation_forest
        self._history: dict[str, Deque[tuple[float, float, float]]] = {}

    def _get_history(self, service: str) -> Deque[tuple[float, float, float]]:
        if service not in self._history:
            self._history[service] = deque(maxlen=self.history_size)
        return self._history[service]

    @staticmethod
    def _zscore(value: float, series: list[float]) -> float:
        if len(series) < 5:
            return 0.0
        mean = sum(series) / len(series)
        var = sum((x - mean) ** 2 for x in series) / len(series)
        std = math.sqrt(var)
        if std < 1e-6:
            return 0.0 if abs(value - mean) < 1e-6 else 5.0
        return (value - mean) / std

    def _isolation_forest_score(self, features: tuple[float, float, float], history: list[tuple[float, float, float]]) -> Optional[float]:
        if not self.use_isolation_forest or len(history) < 20:
            return None
        try:
            from sklearn.ensemble import IsolationForest
            import numpy as np

            X = np.asarray(history, dtype=float)
            model = IsolationForest(n_estimators=50, contamination=0.08, random_state=42)
            model.fit(X)
            raw = float(model.decision_function(np.asarray([features], dtype=float))[0])
            # Decision function is negative for outliers; convert to [0, 1] risk score.
            return max(0.0, min(1.0, 0.5 - raw))
        except Exception:
            return None

    def evaluate(self, metrics: WindowMetrics) -> AnomalyResult:
        """Score a single service window and update rolling baseline history."""
        if metrics.total_events < self.min_events:
            return AnomalyResult(
                is_anomaly=False,
                score=0.0,
                reasons=[],
                severity_hint="INFO",
            )

        history = self._get_history(metrics.service)
        hist_list = list(history)
        features = (
            float(metrics.error_rate),
            float(metrics.p95_latency_ms),
            float(metrics.total_events),
        )

        reasons: list[str] = []
        score = 0.0

        # 1. SLO threshold signals
        if metrics.error_rate >= self.error_rate_threshold:
            reasons.append(
                f"Error rate {metrics.error_rate:.1%} >= threshold {self.error_rate_threshold:.1%}"
            )
            score = max(score, min(1.0, metrics.error_rate / max(self.error_rate_threshold, 0.01) * 0.55))

        if metrics.p95_latency_ms >= self.latency_p95_threshold_ms:
            reasons.append(
                f"p95 latency {metrics.p95_latency_ms:.0f}ms >= threshold {self.latency_p95_threshold_ms:.0f}ms"
            )
            score = max(score, min(1.0, metrics.p95_latency_ms / max(self.latency_p95_threshold_ms, 1.0) * 0.5))

        # 2. Online z-score spike detection against rolling baseline
        err_z = self._zscore(metrics.error_rate, [row[0] for row in hist_list])
        if err_z >= self.zscore_threshold and metrics.error_count > 0:
            reasons.append(f"Error rate spike z-score={err_z:.2f}")
            score = max(score, min(1.0, 0.5 + err_z * 0.1))

        lat_z = self._zscore(metrics.p95_latency_ms, [row[1] for row in hist_list])
        if (
            lat_z >= self.zscore_threshold
            and metrics.p95_latency_ms >= self.latency_p95_threshold_ms * 0.85
            and (metrics.error_count > 0 or metrics.p95_latency_ms >= self.latency_p95_threshold_ms)
        ):
            reasons.append(f"Latency spike z-score={lat_z:.2f}")
            score = max(score, min(1.0, 0.45 + lat_z * 0.08))

        # 3. Optional multivariate IsolationForest check once enough baseline exists
        if_score = self._isolation_forest_score(features, hist_list)
        if if_score is not None and if_score >= 0.65 and metrics.error_count > 0:
            reasons.append(f"IsolationForest outlier score={if_score:.2f}")
            score = max(score, if_score)

        is_anomaly = bool(reasons)
        score = round(min(1.0, score), 3)

        # Update rolling history primarily with normal windows so anomalies don't poison baseline.
        if not is_anomaly or len(history) < 5:
            history.append(features)

        if not is_anomaly:
            severity = "INFO"
        elif metrics.error_count == 0 and metrics.p95_latency_ms < self.latency_p95_threshold_ms * 2:
            # Latency-only jitter without errors should not page as HIGH/CRITICAL.
            severity = "MEDIUM"
        elif metrics.error_rate >= 0.50 or score >= 0.9:
            severity = "CRITICAL"
        elif metrics.error_rate >= 0.30 or score >= 0.75:
            severity = "HIGH"
        elif score >= 0.55:
            severity = "MEDIUM"
        else:
            severity = "LOW"

        return AnomalyResult(
            is_anomaly=is_anomaly,
            score=score,
            reasons=reasons,
            severity_hint=severity,
        )


def compute_classification_metrics(y_true: list[bool], y_pred: list[bool]) -> dict[str, float]:
    """Compute precision, recall, F1, and confusion counts for benchmark evaluation."""
    if len(y_true) != len(y_pred):
        raise ValueError("y_true and y_pred must have equal length")

    tp = sum(1 for t, p in zip(y_true, y_pred) if t and p)
    fp = sum(1 for t, p in zip(y_true, y_pred) if not t and p)
    fn = sum(1 for t, p in zip(y_true, y_pred) if t and not p)
    tn = sum(1 for t, p in zip(y_true, y_pred) if not t and not p)

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0

    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
    }

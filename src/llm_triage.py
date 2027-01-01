"""Provider-agnostic AI incident triage engine.

Only invoked for windows already flagged anomalous by Spark + `anomaly.py`,
with deduplicated log templates instead of raw log bursts.

Supported providers (`LLM_PROVIDER`):
  - mock   : fast deterministic rule-backed triage (zero API keys, offline)
  - gemini : Google Gemini generateContent REST API
  - openai : OpenAI Chat Completions REST API
  - ollama : Local Ollama OpenAI-compatible endpoint
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import asdict, dataclass
from typing import Any

from src.anomaly import AnomalyResult, WindowMetrics


@dataclass
class TriageReport:
    provider: str
    severity: str
    root_cause: str
    impact: str
    recommended_actions: list[str]
    confidence: float
    reasoning: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_triage_prompt(metrics: WindowMetrics, anomaly: AnomalyResult) -> str:
    """Create a compact, noise-reduced JSON prompt for incident root-cause triage."""
    payload = {
        "service": metrics.service,
        "window_start": metrics.window_start,
        "window_end": metrics.window_end,
        "total_events": metrics.total_events,
        "error_count": metrics.error_count,
        "error_rate": round(metrics.error_rate, 4),
        "avg_latency_ms": round(metrics.avg_latency_ms, 1),
        "p95_latency_ms": round(metrics.p95_latency_ms, 1),
        "anomaly_score": anomaly.score,
        "detection_reasons": anomaly.reasons,
        "top_error_templates": metrics.top_templates[:5],
        "sample_trace_ids": metrics.sample_trace_ids[:5],
    }
    return (
        "You are a senior SRE / AIOps incident responder. Analyze this anomalous "
        "streaming log window and respond with STRICT JSON containing keys: "
        "severity (LOW|MEDIUM|HIGH|CRITICAL), root_cause (string), impact (string), "
        "recommended_actions (list of 3 concise imperative strings), "
        "confidence (float 0..1), reasoning (string).\n\n"
        f"WINDOW_SUMMARY:\n{json.dumps(payload, indent=2)}"
    )


def _extract_json_object(text: str) -> dict[str, Any]:
    cleaned = text.strip()
    fenced = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned, re.DOTALL)
    if fenced:
        cleaned = fenced.group(1)
    else:
        brace = re.search(r"(\{.*\})", cleaned, re.DOTALL)
        if brace:
            cleaned = brace.group(1)
    data = json.loads(cleaned)
    if not isinstance(data, dict):
        raise ValueError("LLM response did not decode to a JSON object")
    return data


def mock_triage(metrics: WindowMetrics, anomaly: AnomalyResult) -> TriageReport:
    """Deterministic local triage using template signatures (offline default)."""
    joined = " ".join(str(item.get("template", "")) for item in metrics.top_templates).lower()

    if "connection pool" in joined or "jdbc" in joined or "deadlock" in joined or "db timeout" in joined:
        root_cause = f"Database connection pool saturation or lock contention affecting {metrics.service}."
        impact = "Elevated 503/504 errors and stalled write/read transactions on checkout path."
        actions = [
            "Inspect active DB sessions, long-running queries, and lock waits on orders-db.",
            "Temporarily increase connection pool max size and enable query statement timeout.",
            "Enable circuit breaking / shed load upstream to allow pool recovery.",
        ]
        confidence = 0.88
    elif "jwks" in joined or "signing key" in joined or "token validation" in joined or "auth" in joined:
        root_cause = f"Identity provider / signing-key failure causing widespread auth rejections in {metrics.service}."
        impact = "Users blocked from authenticated API routes; cascading 401/503 errors at gateway."
        actions = [
            "Verify reachability and TLS health of https://idp.internal/keys.",
            "Roll back recent key rotation or extend grace period for previous JWKS kid.",
            "Serve stale cached JWKS safely while IdP recovers.",
        ]
        confidence = 0.9
    elif "outofmemory" in joined or "heap" in joined or "oomkilled" in joined:
        root_cause = f"Memory exhaustion / potential heap leak causing GC thrashing and OOM restarts in {metrics.service}."
        impact = "Severe latency spikes and intermittent pod crashes during payload processing."
        actions = [
            "Capture a heap dump or enable allocation profiling on affected pod instances.",
            "Inspect recent webhook serialization changes and cap max payload size.",
            "Increase memory limit temporarily and perform a rolling restart.",
        ]
        confidence = 0.91
    elif "tls handshake" in joined or "rate limit" in joined or "bad gateway" in joined or "threadpool" in joined:
        root_cause = f"Upstream payment/service degradation triggering cascading 502/503 saturation in {metrics.service}."
        impact = "Degraded checkout throughput, retry queue buildup, and failed requests at gateway."
        actions = [
            "Check upstream provider status page and outbound rate-limit quotas.",
            "Apply exponential backoff with jitter and bound retry queue concurrency.",
            "Activate fallback circuit breaker to protect gateway worker threads.",
        ]
        confidence = 0.85
    elif "tlb" in joined or "kernel" in joined or "parity" in joined or metrics.service.startswith("bgl-"):
        root_cause = f"Hardware/kernel fault cluster detected in {metrics.service} (BGL system alert pattern)."
        impact = "Potential compute node instability, degraded job reliability, or silent task crashes."
        actions = [
            "Isolate and drain affected compute nodes listed in sample trace IDs.",
            "Correlate node-level ECC/TLB error frequency with recent OS or firmware updates.",
            "Schedule hardware diagnostics and verify job checkpoint recovery.",
        ]
        confidence = 0.82
    else:
        root_cause = f"Abnormal error/latency spike detected in {metrics.service}."
        impact = f"{metrics.error_count}/{metrics.total_events} requests failed ({metrics.error_rate:.1%} error rate)."
        actions = [
            "Inspect recent deployments and config changes for this service.",
            "Trace sample_trace_ids in distributed tracing to pinpoint slow spans.",
            "Review top deduplicated error templates and scale replicas if saturated.",
        ]
        confidence = 0.7

    return TriageReport(
        provider="mock",
        severity=anomaly.severity_hint,
        root_cause=root_cause,
        impact=impact,
        recommended_actions=actions,
        confidence=confidence,
        reasoning="; ".join(anomaly.reasons) or "Anomaly threshold exceeded",
    )


class LLMTriageClient:
    """Calls configured LLM provider with per-service cooldown and safe fallback."""

    def __init__(
        self,
        provider: str = "mock",
        model: str = "gemini-2.5-flash",
        api_key: str = "",
        base_url: str = "http://localhost:11434/v1",
        timeout_seconds: int = 15,
        cooldown_seconds: int = 30,
    ) -> None:
        self.provider = (provider or "mock").lower()
        self.model = model
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.cooldown_seconds = cooldown_seconds
        self._last_triage_by_service: dict[str, tuple[float, TriageReport]] = {}

    def _call_gemini(self, prompt: str) -> dict[str, Any]:
        import httpx

        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:generateContent?key={self.api_key}"
        )
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
        }
        with httpx.Client(timeout=self.timeout_seconds) as client:
            resp = client.post(url, json=body)
            resp.raise_for_status()
            data = resp.json()
        text = data["candidates"][0]["content"]["parts"][0]["text"]
        return _extract_json_object(text)

    def _call_openai_compatible(self, prompt: str, url: str, api_key: str) -> dict[str, Any]:
        import httpx

        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        body = {
            "model": self.model,
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": "Respond only with valid JSON."},
                {"role": "user", "content": prompt},
            ],
        }
        with httpx.Client(timeout=self.timeout_seconds) as client:
            resp = client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            data = resp.json()
        text = data["choices"][0]["message"]["content"]
        return _extract_json_object(text)

    def _parse_report(self, raw: dict[str, Any], provider_label: str, fallback: TriageReport) -> TriageReport:
        actions = raw.get("recommended_actions")
        if not isinstance(actions, list) or not actions:
            actions = fallback.recommended_actions
        try:
            confidence = max(0.0, min(1.0, float(raw.get("confidence", fallback.confidence))))
        except (TypeError, ValueError):
            confidence = fallback.confidence
        severity = str(raw.get("severity", fallback.severity)).upper()
        if severity not in {"LOW", "MEDIUM", "HIGH", "CRITICAL"}:
            severity = fallback.severity
        return TriageReport(
            provider=provider_label,
            severity=severity,
            root_cause=str(raw.get("root_cause") or fallback.root_cause),
            impact=str(raw.get("impact") or fallback.impact),
            recommended_actions=[str(a) for a in actions[:5]],
            confidence=round(confidence, 2),
            reasoning=str(raw.get("reasoning") or fallback.reasoning),
        )

    def triage(self, metrics: WindowMetrics, anomaly: AnomalyResult) -> TriageReport:
        now = time.monotonic()
        cached = self._last_triage_by_service.get(metrics.service)
        if cached and (now - cached[0]) < self.cooldown_seconds:
            return cached[1]

        fallback = mock_triage(metrics, anomaly)
        if self.provider == "mock":
            report = fallback
        else:
            prompt = build_triage_prompt(metrics, anomaly)
            try:
                if self.provider == "gemini":
                    if not self.api_key:
                        raise ValueError("LLM_API_KEY / GEMINI_API_KEY is not set")
                    raw = self._call_gemini(prompt)
                    report = self._parse_report(raw, f"gemini:{self.model}", fallback)
                elif self.provider == "openai":
                    if not self.api_key:
                        raise ValueError("LLM_API_KEY / OPENAI_API_KEY is not set")
                    raw = self._call_openai_compatible(
                        prompt,
                        "https://api.openai.com/v1/chat/completions",
                        self.api_key,
                    )
                    report = self._parse_report(raw, f"openai:{self.model}", fallback)
                elif self.provider == "ollama":
                    raw = self._call_openai_compatible(
                        prompt,
                        f"{self.base_url}/chat/completions",
                        self.api_key,
                    )
                    report = self._parse_report(raw, f"ollama:{self.model}", fallback)
                else:
                    raise ValueError(f"Unsupported LLM_PROVIDER: {self.provider}")
            except Exception as exc:
                fallback.reasoning = f"{fallback.reasoning} (LLM fallback due to: {exc})"
                report = fallback

        self._last_triage_by_service[metrics.service] = (now, report)
        return report

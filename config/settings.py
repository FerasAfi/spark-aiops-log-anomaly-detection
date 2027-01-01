"""Centralized environment-driven configuration for the AIOps streaming platform."""

from __future__ import annotations

import os
from dataclasses import dataclass

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    # Broker (Redpanda / Kafka)
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_raw_topic: str = os.getenv("KAFKA_RAW_TOPIC", "logs.raw")
    kafka_incidents_topic: str = os.getenv("KAFKA_INCIDENTS_TOPIC", "incidents.triaged")

    # Spark Structured Streaming
    spark_source: str = os.getenv("SPARK_SOURCE", "kafka")  # "kafka" | "file"
    spark_input_dir: str = os.getenv("SPARK_INPUT_DIR", "./data/incoming")
    spark_checkpoint_dir: str = os.getenv("SPARK_CHECKPOINT_DIR", "./data/checkpoints/aiops")
    spark_lake_dir: str = os.getenv("SPARK_LAKE_DIR", "./data/lake")
    spark_trigger_seconds: int = _env_int("SPARK_TRIGGER_SECONDS", 10)
    spark_window_seconds: int = _env_int("SPARK_WINDOW_SECONDS", 60)
    spark_slide_seconds: int = _env_int("SPARK_SLIDE_SECONDS", 10)
    spark_watermark_seconds: int = _env_int("SPARK_WATERMARK_SECONDS", 30)

    # Hot store for dashboard
    incidents_db_path: str = os.getenv("INCIDENTS_DB_PATH", "./data/aiops.db")

    # Anomaly detection thresholds
    anomaly_error_rate_threshold: float = _env_float("ANOMALY_ERROR_RATE_THRESHOLD", 0.15)
    anomaly_latency_p95_threshold_ms: float = _env_float("ANOMALY_LATENCY_P95_THRESHOLD_MS", 1500.0)
    anomaly_min_events: int = _env_int("ANOMALY_MIN_EVENTS", 5)
    anomaly_zscore_threshold: float = _env_float("ANOMALY_ZSCORE_THRESHOLD", 3.0)

    # LLM triage settings
    llm_provider: str = os.getenv("LLM_PROVIDER", "mock").lower()  # mock | gemini | openai | ollama
    llm_model: str = os.getenv("LLM_MODEL", "gemini-2.5-flash")
    llm_api_key: str = os.getenv("LLM_API_KEY", "") or os.getenv("GEMINI_API_KEY", "") or os.getenv("OPENAI_API_KEY", "")
    llm_base_url: str = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
    llm_timeout_seconds: int = _env_int("LLM_TIMEOUT_SECONDS", 15)
    llm_cooldown_seconds: int = _env_int("LLM_COOLDOWN_SECONDS", 30)
    incident_cooldown_seconds: int = _env_int("INCIDENT_COOLDOWN_SECONDS", 45)


def load_settings() -> Settings:
    """Return a fresh Settings instance reading current environment variables."""
    return Settings()

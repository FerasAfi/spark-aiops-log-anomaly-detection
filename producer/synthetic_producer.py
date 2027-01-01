"""Fault-injected microservice JSON log generator.

Produces realistic OpenTelemetry-style structured logs for a 5-service
e-commerce architecture (`api-gateway`, `auth-service`, `checkout-api`,
`payments-svc`, `orders-db-proxy`).

Supports two output modes:
  - kafka: publishes JSON events to a Redpanda/Kafka topic keyed by service
  - file:  appends rotated micro-batch JSONL files to a directory for Spark file streaming
"""

from __future__ import annotations

import argparse
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from config.settings import load_settings
from src.schema import LogEvent

SERVICES = {
    "api-gateway": ["pod-gw-1a", "pod-gw-2b"],
    "auth-service": ["pod-auth-4c", "pod-auth-8d"],
    "checkout-api": ["pod-checkout-7f9", "pod-checkout-9a2"],
    "payments-svc": ["pod-pay-3e1", "pod-pay-6b5"],
    "orders-db-proxy": ["pod-dbp-1c4", "pod-dbp-5d8"],
}

HEALTHY_TEMPLATES = {
    "api-gateway": [
        ("INFO", 200, (12, 95), "GET /api/v1/products completed for user={user_id} ip={ip}"),
        ("INFO", 200, (18, 120), "POST /api/v1/cart/items completed cart={cart_id}"),
        ("INFO", 200, (8, 45), "Health check passed upstream=checkout-api latency_check=ok"),
    ],
    "auth-service": [
        ("INFO", 200, (10, 65), "JWT verified for user={user_id} scope=read:orders"),
        ("INFO", 200, (25, 110), "Token refreshed for session={session_id}"),
        ("DEBUG", 200, (5, 25), "JWKS cache hit key_id=k-{num}"),
    ],
    "checkout-api": [
        ("INFO", 200, (45, 210), "Order draft validated order={order_id} items={small_num}"),
        ("INFO", 201, (90, 320), "Order submitted order={order_id} total_usd={amount}"),
        ("WARN", 200, (300, 650), "Slow inventory check sku=SKU-{num} retrying=false"),
    ],
    "payments-svc": [
        ("INFO", 200, (80, 350), "Charge authorized txn={txn_id} provider=stripe amount={amount}"),
        ("INFO", 200, (40, 150), "Idempotency key verified key={txn_id}"),
    ],
    "orders-db-proxy": [
        ("INFO", 200, (3, 35), "Query executed table=orders rows={small_num} pool_active={pool}"),
        ("INFO", 200, (4, 42), "Connection acquired from primary postgres://orders-db:5432"),
    ],
}

FAULT_SCENARIOS = {
    "db_pool_exhaustion": {
        "duration_sec": 35,
        "services": ["orders-db-proxy", "checkout-api"],
        "events": {
            "orders-db-proxy": [
                ("ERROR", 503, (4800, 5200), "Connection pool exhausted (active=50/50) waiting for postgres://orders-db:5432"),
                ("ERROR", 504, (5000, 6500), "Timeout acquiring JDBC connection after 5000ms query=SELECT_ORDERS user={user_id}"),
                ("FATAL", 503, (5200, 7000), "Deadlock detected while updating table=orders order={order_id}"),
            ],
            "checkout-api": [
                ("ERROR", 503, (4900, 5600), "Upstream orders-db-proxy returned 503 order={order_id}"),
                ("ERROR", 504, (5000, 6200), "Checkout transaction aborted due to DB timeout txn={txn_id}"),
            ],
        },
    },
    "auth_outage": {
        "duration_sec": 30,
        "services": ["auth-service", "api-gateway"],
        "events": {
            "auth-service": [
                ("ERROR", 500, (1200, 2800), "JWKS fetch failed from https://idp.internal/keys connection refused"),
                ("CRITICAL", 503, (2200, 4100), "Signing key expired kid=k-{num} unable to validate tokens"),
                ("ERROR", 401, (800, 1500), "Token validation failed reason=key_not_found user={user_id}"),
            ],
            "api-gateway": [
                ("ERROR", 401, (1500, 2600), "Auth subrequest failed route=/api/v1/checkout status=503"),
                ("ERROR", 503, (1800, 3200), "Circuit breaker OPEN for upstream auth-service failures=42"),
            ],
        },
    },
    "memory_leak": {
        "duration_sec": 40,
        "services": ["payments-svc"],
        "events": {
            "payments-svc": [
                ("WARN", 200, (1400, 2400), "JVM heap usage critical used=3890MB max=4096MB gc_pause_ms={gc_ms}"),
                ("ERROR", 500, (2800, 5400), "OutOfMemoryError: Java heap space while serializing webhook payload txn={txn_id}"),
                ("FATAL", 503, (3500, 6000), "Container OOMKilled restart_count={small_num} pod=pod-pay-3e1"),
            ],
        },
    },
    "cascading_503": {
        "duration_sec": 35,
        "services": ["api-gateway", "checkout-api", "payments-svc"],
        "events": {
            "payments-svc": [
                ("ERROR", 504, (4500, 8000), "Payment gateway TLS handshake timeout provider=stripe attempt=3"),
                ("ERROR", 503, (4200, 7500), "Rate limit exceeded HTTP 429 from upstream processor txn={txn_id}"),
            ],
            "checkout-api": [
                ("ERROR", 503, (4600, 7900), "Payment authorization failed order={order_id} retry_queue_full=true"),
            ],
            "api-gateway": [
                ("ERROR", 502, (4800, 8200), "Bad gateway from checkout-api active_requests=1240 route=/api/v1/checkout"),
                ("ERROR", 503, (4500, 7600), "Request shed due to threadpool saturation queue_depth={num}"),
            ],
        },
    },
}


def _fill_template(template: str, rng: random.Random) -> str:
    return template.format(
        user_id=f"u-{rng.randint(1000, 9999)}",
        ip=f"10.0.{rng.randint(1, 250)}.{rng.randint(1, 250)}",
        cart_id=f"c-{rng.randint(10000, 99999)}",
        session_id=uuid.uuid4().hex[:12],
        order_id=f"ord-{rng.randint(100000, 999999)}",
        txn_id=f"tx_{uuid.uuid4().hex[:10]}",
        num=rng.randint(100, 999),
        small_num=rng.randint(1, 8),
        amount=f"{rng.uniform(14.0, 499.0):.2f}",
        pool=rng.randint(4, 24),
        gc_ms=rng.randint(650, 2100),
    )


def generate_event(
    rng: random.Random,
    active_fault: Optional[str] = None,
    fault_probability: float = 0.65,
    now: Optional[datetime] = None,
) -> LogEvent:
    """Create a single synthetic LogEvent, injecting fault events when active."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    iso = ts.isoformat().replace("+00:00", "Z")

    scenario = FAULT_SCENARIOS.get(active_fault or "")
    if scenario and rng.random() < fault_probability:
        service = rng.choice(scenario["services"])
        level, status, (lat_lo, lat_hi), tmpl = rng.choice(scenario["events"][service])
    else:
        service = rng.choice(list(SERVICES.keys()))
        level, status, (lat_lo, lat_hi), tmpl = rng.choice(HEALTHY_TEMPLATES[service])

    return LogEvent(
        event_time=iso,
        service=service,
        instance=rng.choice(SERVICES[service]),
        level=level,
        trace_id=uuid.uuid4().hex,
        http_status=status,
        latency_ms=round(rng.uniform(lat_lo, lat_hi), 2),
        message=_fill_template(tmpl, rng),
        source="synthetic",
        ground_truth_alert=active_fault if (scenario and level in ("ERROR", "CRITICAL", "FATAL")) else None,
    )


def _create_kafka_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks=1,
    )


def run_producer(
    mode: str,
    rate_per_sec: float,
    scenario_mode: str,
    bootstrap_servers: str,
    topic: str,
    output_dir: str,
    max_events: Optional[int] = None,
    seed: int = 42,
) -> None:
    rng = random.Random(seed)
    producer = None
    out_path = Path(output_dir)

    if mode == "kafka":
        producer = _create_kafka_producer(bootstrap_servers)
        print(f"[synthetic_producer] Streaming to Kafka topic='{topic}' at {bootstrap_servers} ({rate_per_sec}/s)")
    else:
        out_path.mkdir(parents=True, exist_ok=True)
        print(f"[synthetic_producer] Writing JSONL batches to '{out_path}' ({rate_per_sec}/s)")

    interval = 1.0 / max(rate_per_sec, 0.5)
    scenario_names = list(FAULT_SCENARIOS.keys())
    scenario_idx = 0
    phase_start = time.monotonic()
    active_fault: Optional[str] = None if scenario_mode in ("auto", "healthy") else scenario_mode
    in_fault = scenario_mode not in ("auto", "healthy")
    batch_buffer: list[str] = []
    last_flush = time.monotonic()
    sent = 0

    try:
        while max_events is None or sent < max_events:
            elapsed = time.monotonic() - phase_start
            if scenario_mode == "auto":
                if not in_fault and elapsed >= 25:
                    in_fault = True
                    active_fault = scenario_names[scenario_idx % len(scenario_names)]
                    scenario_idx += 1
                    phase_start = time.monotonic()
                    print(f"[synthetic_producer] >>> INJECTING FAULT: {active_fault}")
                elif in_fault and elapsed >= FAULT_SCENARIOS[active_fault]["duration_sec"]:
                    print(f"[synthetic_producer] <<< RECOVERING FROM: {active_fault}")
                    in_fault = False
                    active_fault = None
                    phase_start = time.monotonic()

            event = generate_event(rng, active_fault=active_fault)
            payload = event.to_json()

            if mode == "kafka" and producer is not None:
                producer.send(topic, key=event.service, value=payload)
            else:
                batch_buffer.append(payload)
                if len(batch_buffer) >= 50 or (time.monotonic() - last_flush) >= 2.0:
                    batch_file = out_path / f"logs_{int(time.time() * 1000)}.jsonl"
                    batch_file.write_text("\n".join(batch_buffer) + "\n", encoding="utf-8")
                    batch_buffer.clear()
                    last_flush = time.monotonic()

            sent += 1
            if sent % 200 == 0:
                print(f"[synthetic_producer] Sent {sent} events (active_fault={active_fault or 'none'})")
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\n[synthetic_producer] Stopped after {sent} events.")
    finally:
        if batch_buffer:
            batch_file = out_path / f"logs_{int(time.time() * 1000)}.jsonl"
            batch_file.write_text("\n".join(batch_buffer) + "\n", encoding="utf-8")
        if producer is not None:
            producer.flush(timeout=5)
            producer.close()


def main() -> None:
    settings = load_settings()
    parser = argparse.ArgumentParser(description="Fault-injected microservice log generator")
    parser.add_argument("--mode", choices=["kafka", "file"], default=os.getenv("PRODUCER_MODE", "kafka"))
    parser.add_argument("--rate", type=float, default=float(os.getenv("PRODUCER_RATE_PER_SEC", "20")))
    parser.add_argument(
        "--scenario",
        default=os.getenv("PRODUCER_FAULT_SCENARIO", "auto"),
        choices=["auto", "healthy", *FAULT_SCENARIOS.keys()],
    )
    parser.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    parser.add_argument("--topic", default=settings.kafka_raw_topic)
    parser.add_argument("--output-dir", default=os.getenv("PRODUCER_OUTPUT_DIR", settings.spark_input_dir))
    parser.add_argument("--max-events", type=int, default=None)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    run_producer(
        mode=args.mode,
        rate_per_sec=args.rate,
        scenario_mode=args.scenario,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        output_dir=args.output_dir,
        max_events=args.max_events,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()

"""Loghub BGL replay producer.

Reads a raw BGL log file (https://github.com/logpai/loghub/tree/master/BGL),
normalizes each line into the shared `LogEvent` JSON format, and streams it
into Kafka/Redpanda or rotated JSONL files for Spark Structured Streaming.

Ground-truth BGL alert tags are stored strictly in `ground_truth_alert` so
they can be used for post-hoc evaluation without leaking into model features.
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from config.settings import load_settings
from src.schema import parse_bgl_line


def _create_kafka_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks=1,
    )


def replay_bgl(
    input_file: str,
    mode: str,
    rate_per_sec: float,
    bootstrap_servers: str,
    topic: str,
    output_dir: str,
    use_current_time: bool = True,
    limit: Optional[int] = None,
) -> int:
    src = Path(input_file)
    if not src.exists():
        raise FileNotFoundError(f"BGL log file not found: {src}")

    producer = None
    out_path = Path(output_dir)
    if mode == "kafka":
        producer = _create_kafka_producer(bootstrap_servers)
        print(f"[bgl_replay] Replaying '{src}' -> Kafka topic='{topic}' ({rate_per_sec}/s)")
    else:
        out_path.mkdir(parents=True, exist_ok=True)
        print(f"[bgl_replay] Replaying '{src}' -> JSONL dir '{out_path}' ({rate_per_sec}/s)")

    interval = 1.0 / max(rate_per_sec, 0.5) if rate_per_sec > 0 else 0.0
    sent = 0
    skipped = 0
    batch_buffer: list[str] = []

    try:
        with src.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if limit is not None and sent >= limit:
                    break
                override_ts = datetime.now(timezone.utc) if use_current_time else None
                event = parse_bgl_line(line, override_event_time=override_ts)
                if event is None:
                    skipped += 1
                    continue

                payload = event.to_json()
                if mode == "kafka" and producer is not None:
                    producer.send(topic, key=event.service, value=payload)
                else:
                    batch_buffer.append(payload)
                    if len(batch_buffer) >= 50:
                        batch_file = out_path / f"bgl_{int(time.time() * 1000)}_{sent}.jsonl"
                        batch_file.write_text("\n".join(batch_buffer) + "\n", encoding="utf-8")
                        batch_buffer.clear()

                sent += 1
                if interval > 0:
                    time.sleep(interval)
    finally:
        if batch_buffer:
            batch_file = out_path / f"bgl_{int(time.time() * 1000)}_{sent}.jsonl"
            batch_file.write_text("\n".join(batch_buffer) + "\n", encoding="utf-8")
        if producer is not None:
            producer.flush(timeout=5)
            producer.close()

    print(f"[bgl_replay] Done. Sent={sent}, skipped={skipped}")
    return sent


def main() -> None:
    settings = load_settings()
    parser = argparse.ArgumentParser(description="Replay Loghub BGL logs into Spark pipeline")
    parser.add_argument("--input", default="./data/sample_bgl.log", help="Path to BGL raw log file")
    parser.add_argument("--mode", choices=["kafka", "file"], default=os.getenv("PRODUCER_MODE", "kafka"))
    parser.add_argument("--rate", type=float, default=50.0, help="Lines per second (0 for max speed)")
    parser.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    parser.add_argument("--topic", default=settings.kafka_raw_topic)
    parser.add_argument("--output-dir", default=settings.spark_input_dir)
    parser.add_argument("--preserve-original-time", action="store_true", help="Keep 2005 BGL timestamps")
    parser.add_argument("--limit", type=int, default=None)
    args = parser.parse_args()

    replay_bgl(
        input_file=args.input,
        mode=args.mode,
        rate_per_sec=args.rate,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        output_dir=args.output_dir,
        use_current_time=not args.preserve_original_time,
        limit=args.limit,
    )


if __name__ == "__main__":
    main()

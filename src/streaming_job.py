"""Apache Spark Structured Streaming job for AIOps Log Intelligence & Incident Triage.

Pipeline stages:
  1. Ingest structured JSON logs from Redpanda/Kafka (`--source kafka`) or a local
     directory of JSONL micro-batches (`--source file`).
  2. Parse event time and apply a watermark for bounded-state streaming aggregations.
  3. Compute per-service sliding-window metrics (volume, error rate, avg/p95 latency)
     plus error message collections and trace IDs.
  4. Inside `foreachBatch`:
       - Deduplicate error messages into compact templates (`src.templates`)
       - Score each service window with `StreamingAnomalyDetector` (zero label leakage)
       - Persist metrics to SQLite (hot UI store) + Parquet (cold lake)
       - Trigger AI incident triage (`src.llm_triage`) ONLY on anomalous windows
       - Publish triaged incidents to Kafka `incidents.triaged` (in Kafka mode)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any, Optional

from config.settings import Settings, load_settings
from src.anomaly import StreamingAnomalyDetector, WindowMetrics
from src.llm_triage import LLMTriageClient
from src.schema import get_spark_log_schema
from src.storage import init_db, save_batch_results
from src.templates import summarize_templates

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def make_incident_id(service: str, window_start: str, window_end: str) -> str:
    raw = f"{service}|{window_start}|{window_end}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def process_window_records(
    records: list[dict[str, Any]],
    detector: StreamingAnomalyDetector,
    triage_client: LLMTriageClient,
    db_path: str,
    kafka_publisher: Optional[Any] = None,
    incidents_topic: str = "incidents.triaged",
    active_incidents: Optional[dict[str, tuple[float, str]]] = None,
    incident_cooldown_seconds: int = 45,
) -> list[dict[str, Any]]:
    """Shared batch processing logic (also directly unit-testable without JVM).

    Returns the list of incident dicts created/updated in this micro-batch.
    """
    metric_rows: list[dict[str, Any]] = []
    incidents_out: list[dict[str, Any]] = []
    now_mono = time.monotonic()

    for rec in records:
        service = str(rec["service"])
        window_start = str(rec["window_start"])
        window_end = str(rec["window_end"])
        total_events = int(rec["total_events"] or 0)
        error_count = int(rec["error_count"] or 0)
        error_rate = (error_count / total_events) if total_events > 0 else 0.0
        avg_latency = float(rec.get("avg_latency_ms") or 0.0)
        p95_latency = float(rec.get("p95_latency_ms") or 0.0)
        error_messages = [m for m in (rec.get("error_messages") or []) if m][:500]
        trace_ids = [str(t) for t in (rec.get("error_traces") or []) if t][:5]
        gt_errors = int(rec.get("ground_truth_error_count") or 0)

        top_templates = summarize_templates(error_messages, top_k=5)
        unique_templates = len({item["template"] for item in summarize_templates(error_messages, top_k=50)})

        metrics = WindowMetrics(
            service=service,
            window_start=window_start,
            window_end=window_end,
            total_events=total_events,
            error_count=error_count,
            error_rate=error_rate,
            avg_latency_ms=avg_latency,
            p95_latency_ms=p95_latency,
            unique_templates=unique_templates,
            top_templates=top_templates,
            sample_trace_ids=trace_ids,
            ground_truth_error_count=gt_errors,
        )

        # IMPORTANT: `metrics.ground_truth_error_count` is never read by detector or LLM.
        anomaly = detector.evaluate(metrics)

        metric_rows.append(
            {
                "service": service,
                "window_start": window_start,
                "window_end": window_end,
                "total_events": total_events,
                "error_count": error_count,
                "error_rate": round(error_rate, 4),
                "avg_latency_ms": round(avg_latency, 2),
                "p95_latency_ms": round(p95_latency, 2),
                "unique_templates": unique_templates,
                "anomaly_score": anomaly.score,
                "is_anomaly": anomaly.is_anomaly,
                "ground_truth_error_count": gt_errors,
            }
        )

        if not anomaly.is_anomaly:
            continue

        # Collapse overlapping sliding-window alerts for the same service into one active card.
        incident_id = make_incident_id(service, window_start, window_end)
        if active_incidents is not None:
            prev = active_incidents.get(service)
            if prev and (now_mono - prev[0]) < incident_cooldown_seconds:
                incident_id = prev[1]
            else:
                active_incidents[service] = (now_mono, incident_id)

        report = triage_client.triage(metrics, anomaly)
        incident = {
            "incident_id": incident_id,
            "service": service,
            "window_start": window_start,
            "window_end": window_end,
            "severity": report.severity,
            "anomaly_score": anomaly.score,
            "error_rate": round(error_rate, 4),
            "p95_latency_ms": round(p95_latency, 2),
            "total_events": total_events,
            "error_count": error_count,
            "provider": report.provider,
            "root_cause": report.root_cause,
            "impact": report.impact,
            "recommended_actions": report.recommended_actions,
            "confidence": report.confidence,
            "reasoning": report.reasoning,
            "top_templates": top_templates,
            "sample_trace_ids": trace_ids,
        }
        incidents_out.append(incident)

    # Deduplicate incidents in the same batch by incident_id (keep highest severity/score).
    deduped_incidents: dict[str, dict[str, Any]] = {}
    for inc in incidents_out:
        existing = deduped_incidents.get(inc["incident_id"])
        if existing is None or inc["anomaly_score"] >= existing["anomaly_score"]:
            deduped_incidents[inc["incident_id"]] = inc
    final_incidents = list(deduped_incidents.values())

    save_batch_results(db_path, metric_rows, final_incidents)

    if kafka_publisher is not None:
        for incident in final_incidents:
            try:
                kafka_publisher.send(
                    incidents_topic,
                    key=incident["service"],
                    value=json.dumps(incident, ensure_ascii=False),
                )
            except Exception as exc:
                print(f"[streaming_job] Failed publishing incident to Kafka: {exc}")
        if final_incidents:
            try:
                kafka_publisher.flush(timeout=3)
            except Exception:
                pass

    return final_incidents


def _create_spark_session(source: str, app_name: str = "AIOps-Log-Intelligence"):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
    )
    if source == "kafka":
        builder = builder.config("spark.jars.packages", SPARK_KAFKA_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "ERROR"))
    return spark


def _create_kafka_incident_producer(bootstrap_servers: str):
    try:
        from kafka import KafkaProducer

        return KafkaProducer(
            bootstrap_servers=bootstrap_servers.split(","),
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: v.encode("utf-8"),
            acks=1,
        )
    except Exception as exc:
        print(f"[streaming_job] Kafka incident producer disabled ({exc})")
        return None


def run_streaming_job(settings: Settings, source: Optional[str] = None) -> None:
    from pyspark.sql import functions as F

    active_source = (source or settings.spark_source).lower()
    init_db(settings.incidents_db_path)

    Path(settings.spark_checkpoint_dir).mkdir(parents=True, exist_ok=True)
    Path(settings.spark_lake_dir).mkdir(parents=True, exist_ok=True)
    if active_source == "file":
        Path(settings.spark_input_dir).mkdir(parents=True, exist_ok=True)

    spark = _create_spark_session(active_source)
    schema = get_spark_log_schema()

    if active_source == "kafka":
        print(
            f"[streaming_job] Reading Kafka stream from {settings.kafka_bootstrap_servers} "
            f"topic='{settings.kafka_raw_topic}'"
        )
        raw_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .option("subscribe", settings.kafka_raw_topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )
        parsed_df = raw_df.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
        kafka_publisher = _create_kafka_incident_producer(settings.kafka_bootstrap_servers)
    elif active_source == "file":
        print(f"[streaming_job] Reading JSONL file stream from '{settings.spark_input_dir}'")
        parsed_df = spark.readStream.format("json").schema(schema).load(settings.spark_input_dir)
        kafka_publisher = None
    else:
        raise ValueError(f"Unsupported SPARK_SOURCE='{active_source}' (expected 'kafka' or 'file')")

    enriched_df = (
        parsed_df.filter(F.col("service").isNotNull() & F.col("event_time").isNotNull())
        .withColumn("event_time_ts", F.to_timestamp("event_time"))
        .filter(F.col("event_time_ts").isNotNull())
        .withColumn(
            "is_error",
            F.when(F.upper(F.col("level")).isin("ERROR", "CRITICAL", "FATAL"), 1).otherwise(0),
        )
        .withColumn(
            "is_gt_alert",
            F.when(F.col("ground_truth_alert").isNotNull(), 1).otherwise(0),
        )
    )

    windowed_df = (
        enriched_df.withWatermark("event_time_ts", f"{settings.spark_watermark_seconds} seconds")
        .groupBy(
            F.window(
                F.col("event_time_ts"),
                f"{settings.spark_window_seconds} seconds",
                f"{settings.spark_slide_seconds} seconds",
            ),
            F.col("service"),
        )
        .agg(
            F.count("*").alias("total_events"),
            F.sum("is_error").alias("error_count"),
            F.coalesce(F.avg("latency_ms"), F.lit(0.0)).alias("avg_latency_ms"),
            F.coalesce(F.expr("percentile_approx(latency_ms, 0.95)"), F.lit(0.0)).alias("p95_latency_ms"),
            F.slice(F.collect_list(F.when(F.col("is_error") == 1, F.col("message"))), 1, 250).alias("error_messages"),
            F.slice(F.collect_set(F.when(F.col("is_error") == 1, F.col("trace_id"))), 1, 10).alias("error_traces"),
            F.sum("is_gt_alert").alias("ground_truth_error_count"),
        )
        .select(
            F.col("service"),
            F.date_format(F.col("window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("window_start"),
            F.date_format(F.col("window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("window_end"),
            "total_events",
            "error_count",
            "avg_latency_ms",
            "p95_latency_ms",
            "error_messages",
            "error_traces",
            "ground_truth_error_count",
        )
    )

    detector = StreamingAnomalyDetector(
        error_rate_threshold=settings.anomaly_error_rate_threshold,
        latency_p95_threshold_ms=settings.anomaly_latency_p95_threshold_ms,
        min_events=settings.anomaly_min_events,
        zscore_threshold=settings.anomaly_zscore_threshold,
    )
    triage_client = LLMTriageClient(
        provider=settings.llm_provider,
        model=settings.llm_model,
        api_key=settings.llm_api_key,
        base_url=settings.llm_base_url,
        timeout_seconds=settings.llm_timeout_seconds,
        cooldown_seconds=settings.llm_cooldown_seconds,
    )

    lake_metrics_path = str(Path(settings.spark_lake_dir) / "window_metrics")
    active_incidents: dict[str, tuple[float, str]] = {}

    def handle_batch(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        # Persist compact cold analytics to Parquet (exclude raw message arrays)
        try:
            (
                batch_df.drop("error_messages", "error_traces")
                .withColumn("batch_id", F.lit(batch_id))
                .write.mode("append")
                .parquet(lake_metrics_path)
            )
        except Exception as exc:
            print(f"[streaming_job] Parquet lake write skipped for batch {batch_id}: {exc}")

        records = [row.asDict(recursive=True) for row in batch_df.collect()]
        incidents = process_window_records(
            records=records,
            detector=detector,
            triage_client=triage_client,
            db_path=settings.incidents_db_path,
            kafka_publisher=kafka_publisher,
            incidents_topic=settings.kafka_incidents_topic,
            active_incidents=active_incidents,
            incident_cooldown_seconds=settings.incident_cooldown_seconds,
        )
        print(
            f"[streaming_job] batch={batch_id} windows={len(records)} "
            f"incidents_triaged={len(incidents)}"
        )

    query = (
        windowed_df.writeStream.outputMode("update")
        .foreachBatch(handle_batch)
        .option("checkpointLocation", settings.spark_checkpoint_dir)
        .trigger(processingTime=f"{settings.spark_trigger_seconds} seconds")
        .start()
    )

    print(
        f"[streaming_job] Started! provider={settings.llm_provider} "
        f"window={settings.spark_window_seconds}s slide={settings.spark_slide_seconds}s "
        f"watermark={settings.spark_watermark_seconds}s"
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("[streaming_job] Stopping stream...")
        query.stop()
    finally:
        if kafka_publisher is not None:
            kafka_publisher.close()
        spark.stop()


def main() -> None:
    settings = load_settings()
    parser = argparse.ArgumentParser(description="Spark Structured Streaming AIOps pipeline")
    parser.add_argument("--source", choices=["kafka", "file"], default=settings.spark_source)
    args = parser.parse_args()
    run_streaming_job(settings=settings, source=args.source)


if __name__ == "__main__":
    main()

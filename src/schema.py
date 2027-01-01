"""Normalized log event schema, Spark StructType, and BGL Loghub parser.

All downstream streaming features strictly exclude `ground_truth_alert` so
benchmark datasets (such as Loghub BGL) can be evaluated without label leakage.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Optional

# BGL raw format (Loghub):
# <AlertTag> <Timestamp> <Date> <Node> <Time> <NodeRepeat> <Type> <Component> <Level> <Content>
# Example normal:  - 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 2005-06-03-15.42.50.363779 R02-M1-N0-C:J12-U11 RAS KERNEL INFO instruction cache parity error corrected
# Example anomaly: KERNDTLB 1118545530 2005.06.11 R30-M0-N9-C:J16-U01 2005-06-11-20.05.30.123456 R30-M0-N9-C:J16-U01 RAS KERNEL FATAL data TLB error interrupt
_BGL_PATTERN = re.compile(
    r"^(?P<label>\S+)\s+"
    r"(?P<epoch>\d+)\s+"
    r"(?P<date>\d{4}\.\d{2}\.\d{2})\s+"
    r"(?P<node>\S+)\s+"
    r"(?P<precise_time>\S+)\s+"
    r"(?P<node_repeat>\S+)\s+"
    r"(?P<msg_type>\S+)\s+"
    r"(?P<component>\S+)\s+"
    r"(?P<level>\S+)\s+"
    r"(?P<content>.*)$"
)

_LEVEL_MAP = {
    "DEBUG": "DEBUG",
    "INFO": "INFO",
    "NOTICE": "INFO",
    "WARN": "WARN",
    "WARNING": "WARN",
    "ERR": "ERROR",
    "ERROR": "ERROR",
    "SEVERE": "ERROR",
    "CRITICAL": "CRITICAL",
    "FATAL": "FATAL",
    "FAILURE": "FATAL",
}


@dataclass
class LogEvent:
    event_time: str
    service: str
    instance: str
    level: str
    trace_id: str
    http_status: Optional[int]
    latency_ms: Optional[float]
    message: str
    source: str = "synthetic"
    # Stored ONLY for offline/streaming precision-recall benchmarking.
    # NEVER passed into anomaly detection features or LLM triage prompts.
    ground_truth_alert: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


def normalize_level(level: str) -> str:
    return _LEVEL_MAP.get((level or "INFO").strip().upper(), "INFO")


def parse_bgl_line(line: str, override_event_time: Optional[datetime] = None) -> Optional[LogEvent]:
    """Parse one raw line from the Loghub BGL dataset into a normalized LogEvent.

    In BGL, column 1 is '-' for normal logs and an alert tag for anomalies.
    We preserve that tag ONLY in `ground_truth_alert` to prevent label leakage.
    """
    text = line.strip()
    if not text:
        return None

    match = _BGL_PATTERN.match(text)
    if not match:
        return None

    groups = match.groupdict()
    label = groups["label"]
    ground_truth = None if label == "-" else label

    if override_event_time is not None:
        ts_iso = override_event_time.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    else:
        ts_iso = (
            datetime.fromtimestamp(int(groups["epoch"]), tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )

    component = groups["component"].lower()
    node = groups["node"]
    level = normalize_level(groups["level"])
    content = groups["content"].strip()

    # Keep trace_id deterministic per node+second for grouping sample events
    trace_id = f"bgl-{groups['epoch']}-{node}"

    return LogEvent(
        event_time=ts_iso,
        service=f"bgl-{component}",
        instance=node,
        level=level,
        trace_id=trace_id,
        http_status=None,
        latency_ms=None,
        message=content,
        source="bgl",
        ground_truth_alert=ground_truth,
    )


def get_spark_log_schema():
    """Return the PySpark StructType matching `LogEvent` JSON payloads."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType(
        [
            StructField("event_time", StringType(), True),
            StructField("service", StringType(), True),
            StructField("instance", StringType(), True),
            StructField("level", StringType(), True),
            StructField("trace_id", StringType(), True),
            StructField("http_status", IntegerType(), True),
            StructField("latency_ms", DoubleType(), True),
            StructField("message", StringType(), True),
            StructField("source", StringType(), True),
            StructField("ground_truth_alert", StringType(), True),
        ]
    )

"""Lightweight log template mining and noise reduction.

Replaces high-cardinality tokens (URLs, IPs, UUIDs, hex blobs, dynamic
key=value IDs, standalone numbers) with typed placeholders so thousands of
raw log lines collapse into a handful of canonical templates before LLM triage.
"""

from __future__ import annotations

import re
from collections import Counter
from typing import Iterable

# Ordered from most specific to most general so placeholders don't collide.
_RULES: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\b[a-z][a-z0-9+.-]*://[^\s,;]+", re.IGNORECASE), "<URI>"),
    (re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b"), "<IP>"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE), "<UUID>"),
    (re.compile(r"\b0x[0-9a-f]+\b", re.IGNORECASE), "<HEX>"),
    (re.compile(r"\b(?:ord|tx|txn|u|c|k|sku)[-_][0-9a-z]{3,}\b", re.IGNORECASE), "<ID>"),
    (re.compile(r"\bpod-[a-z0-9-]+\b", re.IGNORECASE), "<POD>"),
    (re.compile(r"=\d+(?:\.\d+)?(?:ms|mb|gb|kb|s)?\b", re.IGNORECASE), "=<NUM>"),
    (re.compile(r"\b[0-9a-f]{10,}\b", re.IGNORECASE), "<HASH>"),
    (re.compile(r"\b\d+(?:\.\d+)?(?:ms|mb|gb|kb|s)?\b", re.IGNORECASE), "<NUM>"),
]

_WS_RE = re.compile(r"\s+")


def extract_template(message: str) -> str:
    """Convert a raw log message into a normalized template string."""
    if not message:
        return ""
    text = message.strip()
    for pattern, placeholder in _RULES:
        text = pattern.sub(placeholder, text)
    return _WS_RE.sub(" ", text).strip()


def summarize_templates(messages: Iterable[str], top_k: int = 5) -> list[dict[str, object]]:
    """Return the top-k most frequent templates and their occurrence counts."""
    counter: Counter[str] = Counter()
    for msg in messages:
        tmpl = extract_template(msg)
        if tmpl:
            counter[tmpl] += 1
    return [{"template": tmpl, "count": count} for tmpl, count in counter.most_common(top_k)]

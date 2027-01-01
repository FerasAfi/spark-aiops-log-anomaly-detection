"""Tests for log template mining and noise reduction."""

from src.templates import extract_template, summarize_templates


def test_extract_template_normalizes_dynamic_tokens():
    msg1 = "Timeout acquiring JDBC connection after 5000ms query=SELECT_ORDERS user=u-1234"
    msg2 = "Timeout acquiring JDBC connection after 6120ms query=SELECT_ORDERS user=u-9876"
    t1 = extract_template(msg1)
    t2 = extract_template(msg2)
    assert t1 == t2
    assert "<NUM>" in t1
    assert "<ID>" in t1


def test_extract_template_replaces_uris_and_ips():
    msg = "Failed calling postgres://orders-db:5432 from 10.0.42.19:8080 addr=0xdeadbeef"
    tmpl = extract_template(msg)
    assert "<URI>" in tmpl
    assert "<IP>" in tmpl
    assert "<HEX>" in tmpl


def test_summarize_templates_collapses_bursts():
    msgs = [
        "Upstream orders-db-proxy returned 503 order=ord-100001",
        "Upstream orders-db-proxy returned 503 order=ord-200002",
        "Upstream orders-db-proxy returned 503 order=ord-300003",
        "Deadlock detected while updating table=orders order=ord-400004",
    ]
    summary = summarize_templates(msgs, top_k=2)
    assert len(summary) == 2
    assert summary[0]["count"] == 3
    assert summary[1]["count"] == 1

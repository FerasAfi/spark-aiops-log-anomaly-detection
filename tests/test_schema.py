"""Tests for log schema normalization and BGL parser."""

from datetime import datetime, timezone

from src.schema import normalize_level, parse_bgl_line


def test_parse_bgl_normal_line():
    line = (
        "- 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 "
        "2005-06-03-15.42.50.363779 R02-M1-N0-C:J12-U11 "
        "RAS KERNEL INFO instruction cache parity error corrected"
    )
    event = parse_bgl_line(line)
    assert event is not None
    assert event.source == "bgl"
    assert event.service == "bgl-kernel"
    assert event.level == "INFO"
    assert event.ground_truth_alert is None
    assert "instruction cache parity" in event.message


def test_parse_bgl_alert_preserves_ground_truth_separately():
    line = (
        "KERNDTLB 1118545530 2005.06.11 R30-M0-N9-C:J16-U01 "
        "2005-06-11-20.05.30.123456 R30-M0-N9-C:J16-U01 "
        "RAS KERNEL FATAL data TLB error interrupt"
    )
    override = datetime(2026, 12, 27, 21, 0, 0, tzinfo=timezone.utc)
    event = parse_bgl_line(line, override_event_time=override)
    assert event is not None
    assert event.ground_truth_alert == "KERNDTLB"
    assert event.level == "FATAL"
    assert event.event_time == "2026-12-27T21:00:00Z"
    assert "KERNDTLB" not in event.message


def test_parse_bgl_invalid_or_blank():
    assert parse_bgl_line("") is None
    assert parse_bgl_line("not a valid bgl line") is None


def test_normalize_level():
    assert normalize_level("severe") == "ERROR"
    assert normalize_level("FAILURE") == "FATAL"
    assert normalize_level("notice") == "INFO"

"""Unit tests for metric/log schema generators."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "kafka-producers"))

from schemas import metric_event, log_event


def test_metric_event_fields():
    m = metric_event("tenant-a", base_rps=200, base_error_rate=0.001, base_p99_ms=120)
    assert m["tenant_id"] == "tenant-a"
    assert m["request_rate"] >= 0
    assert 0 <= m["error_rate"] <= 1
    assert m["p99_latency_ms"] >= 0
    assert m["total_requests"] >= 0
    assert "timestamp_ms" in m
    assert "service" in m


def test_metric_event_breach_raises_error_rate():
    normal  = metric_event("tenant-a", 200, 0.001, 120, breach=False)
    breached = metric_event("tenant-a", 200, 0.001, 120, breach=True)
    # Breach mode should produce higher error rates on average
    # Sample 50 events to get a stable average
    breach_errors = [
        metric_event("tenant-a", 200, 0.001, 120, breach=True)["error_rate"]
        for _ in range(50)
    ]
    assert sum(breach_errors) / len(breach_errors) > 0.01


def test_log_event_fields():
    l = log_event("tenant-b")
    assert l["tenant_id"] == "tenant-b"
    assert l["level"] in ("INFO", "WARN", "ERROR")
    assert len(l["trace_id"]) == 12
    assert "service" in l
    assert "message" in l


def test_log_event_breach_skews_error():
    levels = [log_event("tenant-a", breach=True)["level"] for _ in range(100)]
    error_pct = levels.count("ERROR") / len(levels)
    # Breach mode should produce >10% ERROR logs (normally ~5-7%)
    assert error_pct > 0.10


def test_metric_event_nonnegative():
    for _ in range(20):
        m = metric_event("tenant-a", 200, 0.001, 120)
        assert m["request_rate"] >= 0
        assert m["error_rate"] >= 0
        assert m["p99_latency_ms"] >= 0
        assert m["total_requests"] >= 0
        assert m["error_count"] >= 0

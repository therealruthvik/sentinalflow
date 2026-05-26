"""
Message schemas for tenant metric and log streams.
Resume: Multi-tenant Kafka topic isolation at scale
"""
import random
from datetime import datetime, timezone
from typing import Literal

SERVICES = ["api-gateway", "auth-service", "data-service", "cache-service"]

LOG_MESSAGES: dict[str, list[str]] = {
    "INFO":  ["Request processed", "Cache hit", "DB query OK", "Auth success", "Response sent"],
    "WARN":  ["High latency detected", "Cache miss", "Retry attempt #1", "Rate limit approaching"],
    "ERROR": ["Connection timeout", "DB query failed", "Auth rejected", "Circuit breaker open"],
}


def now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def metric_event(tenant_id: str, base_rps: float, base_error_rate: float,
                 base_p99_ms: float, breach: bool = False) -> dict:
    """One metric event with Gaussian jitter around baseline values."""
    def jitter(v: float, pct: float = 0.15) -> float:
        return max(0.0, v * (1 + random.gauss(0, pct)))

    error_rate = random.uniform(0.05, 0.15) if breach else jitter(base_error_rate, 0.30)
    rps        = jitter(base_rps)
    p99        = jitter(base_p99_ms, 0.20) * (random.uniform(3, 6) if breach else 1.0)

    return {
        "tenant_id":       tenant_id,
        "timestamp_ms":    now_ms(),
        "service":         random.choice(SERVICES),
        "request_rate":    round(rps, 2),
        "error_rate":      round(error_rate, 6),
        "p99_latency_ms":  round(p99, 2),
        "p50_latency_ms":  round(jitter(base_p99_ms * 0.25, 0.10), 2),
        "total_requests":  int(rps),
        "error_count":     int(error_rate * rps),
    }


def log_event(tenant_id: str, breach: bool = False) -> dict:
    """One structured log event."""
    if breach and random.random() < 0.40:
        level: Literal["INFO", "WARN", "ERROR"] = "ERROR"
    else:
        level = random.choices(["INFO", "WARN", "ERROR"], weights=[75, 18, 7])[0]

    return {
        "tenant_id":    tenant_id,
        "timestamp_ms": now_ms(),
        "level":        level,
        "service":      random.choice(SERVICES),
        "message":      random.choice(LOG_MESSAGES[level]),
        "trace_id":     f"{random.randint(0, 0xffffffffffff):012x}",
    }

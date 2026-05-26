#!/usr/bin/env python3
"""
Bridges slo-aggregates Kafka topic → Prometheus Pushgateway.

Data flow: Spark → slo-aggregates → [this script] → Pushgateway → Prometheus → Grafana

Run alongside producer.py and spark-submit-slo.sh.
"""
import json
from confluent_kafka import Consumer, KafkaException
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

BOOTSTRAP_SERVERS = "localhost:19092"
PUSHGATEWAY_URL   = "localhost:9091"
TOPIC             = "slo-aggregates"

registry = CollectorRegistry()

g_rps      = Gauge("sentinalflow_request_rate",  "Avg requests/sec",    ["tenant_id", "service"], registry=registry)
g_err      = Gauge("sentinalflow_error_rate",     "Avg error rate",      ["tenant_id", "service"], registry=registry)
g_p99      = Gauge("sentinalflow_p99_latency_ms", "Avg P99 latency ms",  ["tenant_id", "service"], registry=registry)
g_p50      = Gauge("sentinalflow_p50_latency_ms", "Avg P50 latency ms",  ["tenant_id", "service"], registry=registry)
g_burn     = Gauge("sentinalflow_slo_burn_rate",  "SLO burn rate",       ["tenant_id", "service"], registry=registry)
g_requests = Gauge("sentinalflow_total_requests", "Total requests in window", ["tenant_id", "service"], registry=registry)
g_errors   = Gauge("sentinalflow_total_errors",   "Total errors in window",   ["tenant_id", "service"], registry=registry)


def handle(payload: dict) -> None:
    t = payload["tenant_id"]
    s = payload["service"]
    g_rps     .labels(t, s).set(payload["avg_rps"])
    g_err     .labels(t, s).set(payload["avg_error_rate"])
    g_p99     .labels(t, s).set(payload["avg_p99_ms"])
    g_p50     .labels(t, s).set(payload["avg_p50_ms"])
    g_burn    .labels(t, s).set(payload["slo_burn_rate"])
    g_requests.labels(t, s).set(payload["total_requests"])
    g_errors  .labels(t, s).set(payload["total_errors"])

    push_to_gateway(PUSHGATEWAY_URL, job="sentinalflow-bridge", registry=registry)
    print(f"[PUSH] {t}/{s} burn={payload['slo_burn_rate']:.2f} err={payload['avg_error_rate']:.5f}")


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP_SERVERS,
        "group.id":           "sentinalflow-bridge",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])
    print(f"Bridging {TOPIC} → Pushgateway at {PUSHGATEWAY_URL}. Ctrl+C to stop.")

    try:
        while True:
            msg = consumer.poll(timeout=2.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            try:
                handle(json.loads(msg.value()))
            except Exception as e:
                print(f"[WARN] Skipped message: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

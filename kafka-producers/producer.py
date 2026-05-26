#!/usr/bin/env python3
"""
Simulates per-tenant metric and log streams into Kafka.

Resume: Multi-tenant Kafka topic isolation at scale

Usage:
  python producer.py                        # all tenants, normal traffic
  python producer.py --breach               # all tenants, SLO-breaching traffic
  python producer.py --tenant tenant-a      # single tenant
  python producer.py --breach --tenant tenant-b --interval 0.1
"""
import argparse
import json
import time
from datetime import datetime

from confluent_kafka import Producer

from schemas import log_event, metric_event

BOOTSTRAP_SERVERS = "localhost:19092"

# Baseline SLO parameters per tenant
TENANTS: dict[str, dict] = {
    "tenant-a": {"base_rps": 200, "base_error_rate": 0.001, "base_p99_ms": 120},
    "tenant-b": {"base_rps": 500, "base_error_rate": 0.002, "base_p99_ms": 200},
}


def _delivery_report(err, msg):
    if err:
        print(f"[DELIVERY ERROR] topic={msg.topic()} err={err}")


def run(tenants: dict, breach: bool, interval: float) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    label = "[BREACH]" if breach else "[NORMAL]"

    print(f"Producing to {list(tenants)} | breach={breach} | interval={interval}s | Ctrl+C to stop")

    try:
        while True:
            for tenant_id, cfg in tenants.items():
                m = metric_event(tenant_id, **cfg, breach=breach)
                producer.produce(
                    topic=f"{tenant_id}-metrics",
                    key=tenant_id,
                    value=json.dumps(m),
                    callback=_delivery_report,
                )

                l = log_event(tenant_id, breach=breach)
                producer.produce(
                    topic=f"{tenant_id}-logs",
                    key=tenant_id,
                    value=json.dumps(l),
                    callback=_delivery_report,
                )

            producer.poll(0)

            ts = datetime.now().strftime("%H:%M:%S")
            print(f"{label} {ts} | " + " | ".join(
                f"{t}: rps={metric_event(t, **cfg)['request_rate']:.0f} "
                f"err={metric_event(t, **cfg)['error_rate']:.4f}"
                for t, cfg in tenants.items()
            ))

            time.sleep(interval)

    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        print("Flushed. Stopped.")


def main() -> None:
    p = argparse.ArgumentParser(description="SentinalFlow tenant stream simulator")
    p.add_argument("--breach",   action="store_true", help="Simulate SLO breach (high error rate + latency)")
    p.add_argument("--tenant",   default=None,        help="Single tenant ID (default: all)")
    p.add_argument("--interval", type=float, default=0.5, help="Seconds between message batches (default: 0.5)")
    args = p.parse_args()

    if args.tenant:
        if args.tenant not in TENANTS:
            print(f"Unknown tenant '{args.tenant}'. Valid: {list(TENANTS)}")
            raise SystemExit(1)
        tenants = {args.tenant: TENANTS[args.tenant]}
    else:
        tenants = TENANTS

    run(tenants, breach=args.breach, interval=args.interval)


if __name__ == "__main__":
    main()

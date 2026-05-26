#!/usr/bin/env python3
"""
Quick sanity check — consume 10 messages from each tenant topic and print them.
Not part of the pipeline; used to verify producer is working.
"""
import json
from confluent_kafka import Consumer, KafkaException

BOOTSTRAP_SERVERS = "localhost:19092"
TOPICS = ["tenant-a-metrics", "tenant-b-metrics", "tenant-a-logs", "tenant-b-logs"]
MAX_PER_TOPIC = 5

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id":          "sentinalflow-check",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(TOPICS)

seen: dict[str, int] = {t: 0 for t in TOPICS}

try:
    while any(v < MAX_PER_TOPIC for v in seen.values()):
        msg = consumer.poll(timeout=5.0)
        if msg is None:
            print("No message (timeout) — is producer.py running?")
            break
        if msg.error():
            raise KafkaException(msg.error())
        topic = msg.topic()
        if seen[topic] < MAX_PER_TOPIC:
            payload = json.loads(msg.value())
            print(f"[{topic}] {payload}")
            seen[topic] += 1
finally:
    consumer.close()

print("\nSeen counts:", seen)

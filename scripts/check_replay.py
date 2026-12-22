"""Check a fresh test broker against the saved default publication order."""

import json
import os
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from time import monotonic

from confluent_kafka import Consumer, TopicPartition

expected = defaultdict(list)
seen = defaultdict(list)
partitions = {}
high = {}
totals = Counter()
for line in Path("data/replay/events.jsonl").read_text().splitlines():
    row = json.loads(line)
    key = row["key"]
    expected[key].append((row["identity"], row["payload"]))
    try:
        trip = json.loads(row["payload"])
        trip["fare_cents"]
    except (json.JSONDecodeError, KeyError):
        totals["malformed"] += 1
        continue
    now = int(datetime.fromisoformat(trip["event_time"]).timestamp())
    latest = high.get(key, now)
    if now < latest:
        end = now // 60 * 60 + 60
        if latest >= end:
            totals["past_end"] += 1
        totals["expired" if latest >= end + 30 else "within"] += 1
    high[key] = max(now, latest)

client = Consumer(
    {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "replay-test",
        "enable.auto.commit": False,
    }
)
try:
    assignments = [TopicPartition("trips", i, 0) for i in range(3)]
    count = sum(len(rows) for rows in expected.values())
    if sum(client.get_watermark_offsets(tp, timeout=10)[1] for tp in assignments) != count:
        raise RuntimeError("Expected a clean broker with exactly one replay")
    client.assign(assignments)
    deadline = monotonic() + 60
    remaining = count
    while remaining and monotonic() < deadline:
        for msg in client.consume(min(remaining, 1000), timeout=1):
            if msg.error():
                raise RuntimeError(msg.error())
            key = msg.key().decode()
            if partitions.setdefault(key, msg.partition()) != msg.partition():
                raise RuntimeError(f"Zone {key} changed partitions")
            identity = dict(msg.headers())["replay-id"].decode()
            seen[key].append((identity, msg.value().decode()))
            remaining -= 1
finally:
    client.close()

if seen != expected:
    raise RuntimeError("Payload or ordering mismatch")
if (
    totals["past_end"] < count * 0.05
    or totals["within"] < count * 0.05
    or totals["expired"] < 1
    or totals["malformed"] < count * 0.01
):
    raise RuntimeError(f"Fault rates too low: {totals}")
print(f"Verified {count} messages across {len(seen)} zones. Faults: {dict(totals)}")

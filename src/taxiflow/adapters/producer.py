"""Persist the exact send order, then replay it with explicit delivery accounting."""

import gzip
import json
import os
import time
from dataclasses import asdict
from pathlib import Path

from confluent_kafka import Producer

from taxiflow.config import WindowSettings
from taxiflow.processing.replay import Faults, Record, delay, schedule


def prepare(path: Path) -> None:
    faults = Faults(
        int(os.getenv("REPLAY_SEED", "42")),
        float(os.getenv("WITHIN_RATE", "0.05")),
        float(os.getenv("EXPIRED_RATE", "0.03")),
        float(os.getenv("MALFORMED_RATE", "0.02")),
    )
    with gzip.open("data/sample/trips.jsonl.gz", "rt", encoding="utf-8") as src:
        records = schedule(src.read().splitlines(), faults, WindowSettings.from_env(os.environ))
    temp = path.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8", newline="\n") as out:
        for record in records:
            print(json.dumps(asdict(record), sort_keys=True), file=out)
    temp.replace(path)


def publish(path: Path, speed: float) -> None:
    client = Producer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "enable.idempotence": True,
            "delivery.timeout.ms": 30000,
        }
    )
    sent = acknowledged = failed = 0

    def delivered(error: object, message: object) -> None:
        nonlocal acknowledged, failed
        if error is None:
            acknowledged += 1
        else:
            failed += 1
            print(f"Delivery failed: {error}")

    started = time.monotonic()
    topic = os.getenv("TRIPS_TOPIC", "trips")
    with path.open(encoding="utf-8") as replay:
        for line in replay:
            record = Record(**json.loads(line))
            if not sent:
                first = record.send_at
            pause = delay(time.monotonic() - started, record.send_at - first, speed)
            if pause:
                time.sleep(pause)
            client.produce(
                topic,
                key=record.key,
                value=record.payload,
                headers={"replay-id": record.identity.encode()},
                on_delivery=delivered,
            )
            client.poll(0)
            sent += 1
    pending = client.flush(35)
    print(f"sent={sent} acknowledged={acknowledged} failed={failed} pending={pending}")
    if pending or failed or not sent or sent != acknowledged:
        raise RuntimeError("Incomplete replay")


if __name__ == "__main__":
    path = Path("data/replay/events.jsonl")
    prepare(path)
    publish(path, float(os.getenv("REPLAY_SPEED", "60")))

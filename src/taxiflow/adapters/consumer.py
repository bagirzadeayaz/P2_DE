"""Consume a batch, commit its database effects, then acknowledge offsets."""

import os
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import psycopg
from confluent_kafka import Consumer, Message, TopicPartition

from taxiflow.adapters.bootstrap import connect
from taxiflow.config import WindowSettings
from taxiflow.processing.windows import Totals, Trip, classify, parse


def persist(
    db: psycopg.Connection[tuple[Any, ...]], batch: list[Message], settings: WindowSettings
) -> int:
    unique: dict[str, tuple[Message, Trip | str]] = {}
    for msg in batch:
        try:
            trip = parse(msg.value() or b"", msg.key())
            unique.setdefault("trip:" + trip.identity, (msg, trip))
        except ValueError as error:
            source = dict(msg.headers() or []).get("replay-id")
            fallback = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
            identity = "bad:" + (
                source.hex()
                if isinstance(source, bytes) and source and len(source) <= 128
                else fallback
            )
            unique.setdefault(identity, (msg, str(error)))

    with db.transaction(), db.cursor() as cur:
        # Serialize the short read-modify-write of per-zone event-time progress.
        cur.execute("SELECT pg_advisory_xact_lock(87002)")
        cur.execute(
            """INSERT INTO processed_events
               SELECT * FROM unnest(%s::text[], %s::text[], %s::int[], %s::bigint[])
               ON CONFLICT DO NOTHING RETURNING identity""",
            (
                list(unique),
                [m.topic() for m, _ in unique.values()],
                [m.partition() for m, _ in unique.values()],
                [m.offset() for m, _ in unique.values()],
            ),
        )
        fresh = {row[0] for row in cur}
        if not fresh:
            return 0
        cur.execute("SELECT zone_id, max_second FROM entity_watermarks")
        maxima = {row[0]: row[1] for row in cur}
        before = maxima.copy()
        totals: dict[tuple[int, int], Totals] = defaultdict(Totals)
        bad = []
        late = []
        for identity, (msg, event) in unique.items():
            if identity not in fresh:
                continue
            if isinstance(event, str):
                bad.append(
                    (
                        identity,
                        msg.value() or b"",
                        event,
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                    )
                )
                continue
            decision = classify(event, maxima, settings)
            if decision.closed:
                late.append((identity, event.zone, decision.start, decision.watermark, msg.value()))
            else:
                totals[event.zone, decision.start].add(event)

        cur.executemany("INSERT INTO dead_letter_events VALUES (%s,%s,%s,%s,%s,%s)", bad)
        cur.executemany("INSERT INTO late_events VALUES (%s,%s,%s,%s,%s)", late)
        cur.executemany(
            """INSERT INTO entity_watermarks VALUES (%s,%s)
               ON CONFLICT (zone_id) DO UPDATE SET max_second = excluded.max_second""",
            [(zone, t) for zone, t in maxima.items() if before.get(zone) != t],
        )
        cur.executemany(
            """INSERT INTO window_aggregates AS w
                 (zone_id, window_start, trip_count, fare_sum_cents) VALUES (%s,%s,%s,%s)
               ON CONFLICT (zone_id, window_start) DO UPDATE SET
                 trip_count = w.trip_count + excluded.trip_count,
                 fare_sum_cents = w.fare_sum_cents + excluded.fare_sum_cents""",
            [(z, s, t.count, t.cents) for (z, s), t in totals.items()],
        )
    return len(fresh)


def consume() -> None:
    settings = WindowSettings.from_env(os.environ)
    client = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": os.getenv("CONSUMER_GROUP", "taxiflow-windows-v1"),
            "session.timeout.ms": 12000,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    chunk = int(os.getenv("BATCH_SIZE", "500"))
    if not 1 <= chunk <= 10000:
        raise ValueError("BATCH_SIZE must be between 1 and 10000")
    client.subscribe([os.getenv("TRIPS_TOPIC", "trips")])
    try:
        with connect() as db:
            db.autocommit = True
            while True:
                batch = client.consume(chunk, timeout=1)
                if client.assignment():
                    Path("/tmp/consumer-ready").touch()
                if not batch:
                    continue
                offsets: dict[tuple[str, int], int] = {}
                for msg in batch:
                    if msg.error():
                        raise RuntimeError(msg.error())
                    topic, partition, offset = msg.topic(), msg.partition(), msg.offset()
                    if topic is None or partition is None or offset is None:
                        raise RuntimeError("Missing Kafka coordinates")
                    offsets[topic, partition] = offset + 1
                started = time.monotonic()
                fresh = persist(db, batch, settings)
                if fresh < len(batch):
                    print(f"Redelivered records: {len(batch) - fresh}")
                if os.getenv("TEST_CRASH_AFTER_WRITE") == "1":
                    print(f"Test stop after database commit: {fresh} new records")
                    os._exit(71)
                positions = [TopicPartition(t, p, n) for (t, p), n in offsets.items()]
                committed = client.commit(offsets=positions, asynchronous=False)
                if not committed or any(tp.error for tp in committed):
                    raise RuntimeError("Kafka offset acknowledgement failed")
                print(f"batch={len(batch)} new={fresh} elapsed={time.monotonic() - started:.3f}s")
    finally:
        client.close()


if __name__ == "__main__":
    consume()

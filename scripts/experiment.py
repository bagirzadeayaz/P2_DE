"""Exercise real clients in a unique schema and topic for each trial."""

import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql
from verify import verify

from taxiflow.adapters.bootstrap import connect, migrate
from taxiflow.adapters.producer import prepare, publish

READY = Path("/tmp/consumer-ready")
FILE = Path("/tmp/experiment.jsonl")


def start(log, crash):
    READY.unlink(missing_ok=True)
    return subprocess.Popen(
        [sys.executable, "-u", "-m", "taxiflow.adapters.consumer"],
        stdout=log,
        stderr=subprocess.STDOUT,
        env={**os.environ, "TEST_CRASH_AFTER_WRITE": "1" if crash else "0"},
    )


def wait_for(proc, done):
    deadline = time.monotonic() + 90
    while not done():
        if proc.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError("Consumer stopped or timed out")
        time.sleep(0.025)


def trial(batch, crash=False):
    name = "trial_" + uuid4().hex
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    admin.create_topics([NewTopic(name, 3, 1)], request_timeout=30)[name].result()
    with connect() as control:
        control.autocommit = True
        control.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        os.environ.update(
            PGOPTIONS=f"-c search_path={name}",
            TRIPS_TOPIC=name,
            CONSUMER_GROUP=name,
            BATCH_SIZE=str(batch),
        )
        try:
            migrate(Path("sql"))
            return run_workload(batch, crash)
        finally:
            os.environ.pop("PGOPTIONS")
            control.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
            admin.delete_topics([name], request_timeout=30)[name].result()


def snapshot(db):
    return [
        db.execute("SELECT * FROM window_aggregates ORDER BY 1,2").fetchall(),
        db.execute("SELECT * FROM entity_watermarks ORDER BY 1").fetchall(),
        db.execute("SELECT * FROM late_events ORDER BY 1").fetchall(),
        db.execute(
            "SELECT identity, payload, reason FROM dead_letter_events ORDER BY 1"
        ).fetchall(),
    ]


def wait_until_committed(proc):
    # Empty lag, unlike an unchanged row count, proves the second copy was consumed.
    probe = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": os.environ["CONSUMER_GROUP"],
            "enable.auto.commit": False,
        }
    )
    try:
        parts = [TopicPartition(os.environ["TRIPS_TOPIC"], i) for i in range(3)]
        ends = [probe.get_watermark_offsets(tp, timeout=10)[1] for tp in parts]

        def caught_up():
            offsets = probe.committed(parts, timeout=10)
            return all(max(0, tp.offset) == end for tp, end in zip(offsets, ends, strict=True))

        wait_for(proc, caught_up)
    finally:
        probe.close()


def check_burst(db, proc, original):
    # One partition guarantees that the valid probe follows the entire burst.
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topic = os.environ["TRIPS_TOPIC"]
    payloads = [b"\xff", b"{", b'{"event_id":"bad","event_time":"2099-01-01T00:00:00Z"}'] * 200
    for payload in payloads:
        producer.produce(topic, partition=0, key=b"1", value=payload)
    probe = {
        "event_id": "after-burst",
        "event_time": "2025-01-16T00:01:00Z",
        "zone_id": 1,
        "fare_cents": 1234,
    }
    producer.produce(topic, partition=0, key=b"1", value=json.dumps(probe))
    if producer.flush(30):
        raise RuntimeError("Burst publication timed out")
    wait_until_committed(proc)
    letters = db.execute(
        "SELECT payload, reason FROM dead_letter_events "
        "WHERE starts_with(identity, %s) ORDER BY kafka_offset",
        (f"bad:{topic}:",),
    ).fetchall()
    if [p for p, _ in letters] != payloads or not all(reason for _, reason in letters):
        raise RuntimeError("Missing, altered or unexplained dead letters")
    result = snapshot(db)
    new_window = db.execute(
        "SELECT * FROM window_aggregates WHERE zone_id=1 "
        "AND window_start=extract(epoch FROM timestamptz '2025-01-16 00:01:00+00')"
    ).fetchone()
    if not new_window or new_window[2:] != (1, 1234, 1234):
        raise RuntimeError("Valid trip after the burst was lost or misclassified")
    result[0].remove(new_window)
    if result[0] != original[0] or result[2] != original[2]:
        raise RuntimeError("Burst corrupted the existing windows or late records")
    print("600 consecutive malformed messages retained with reasons. Valid probe accepted.")


def run_workload(batch, crash):
    count = len(FILE.read_bytes().splitlines())
    with tempfile.TemporaryFile(mode="w+t") as log, connect() as db:
        db.autocommit = True
        proc = start(log, crash)
        try:
            wait_for(proc, READY.exists)
            start_at = time.monotonic()
            publish(FILE, 0)
            if crash:
                if proc.wait(timeout=60) != 71:
                    raise RuntimeError("Expected a stop between the two commits")
                proc = start(log, False)
            wait_for(
                proc,
                lambda: db.execute("SELECT count(*) FROM processed_events").fetchone()[0] == count,
            )
            elapsed = time.monotonic() - start_at
            verify(FILE)
            reference = snapshot(db)
            if crash:
                wait_until_committed(proc)
                # Check now, before the deliberate second publish can produce duplicates.
                log.seek(0)
                recovery_log = log.read()
                if "Redelivered records:" not in recovery_log:
                    raise RuntimeError(f"Redelivery not observed: {recovery_log}")
                ledger = db.execute("SELECT * FROM processed_events ORDER BY 1").fetchall()
                publish(FILE, 0)
                wait_until_committed(proc)
                if db.execute("SELECT * FROM processed_events ORDER BY 1").fetchall() != ledger:
                    raise RuntimeError("Republishing changed the original Kafka positions")
                if snapshot(db) != reference:
                    raise RuntimeError("Republishing changed the database results")
                verify(FILE)
                print("Full second replay acknowledged with identical database results.")
                check_burst(db, proc, reference)
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=15)
            log.seek(0)
            output = log.read()
            if sys.exc_info()[0]:
                print(output)
        rate = count / elapsed
        print(f"batch={batch} crash={crash} elapsed={elapsed:.3f}s throughput={rate:.1f}/s")
        return reference, rate


if __name__ == "__main__":
    prepare(FILE)
    repeated = FILE.with_suffix(".repeat")
    prepare(repeated)
    if FILE.read_bytes() != repeated.read_bytes():
        raise RuntimeError("Same-seed replay files differ")
    if sys.argv[1:] == ["benchmark"]:
        samples = {50: [], 500: []}
        for _ in range(3):
            for size in samples:
                samples[size].append(trial(size)[1])
        for size, speeds in samples.items():
            print(f"batch={size} median={statistics.median(speeds):.1f}/s")
    else:
        baseline, _ = trial(500)
        recovered, _ = trial(500, crash=True)
        if recovered != baseline:
            raise RuntimeError("Recovered tables differ from the uninterrupted reference")
        print("Redelivery observed and recovered results match the uninterrupted run.")

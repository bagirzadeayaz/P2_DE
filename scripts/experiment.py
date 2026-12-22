"""Exercise real clients in a unique schema and topic for each trial."""

import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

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
            snapshot = [
                db.execute("SELECT * FROM window_aggregates ORDER BY 1,2").fetchall(),
                db.execute("SELECT * FROM entity_watermarks ORDER BY 1").fetchall(),
                db.execute("SELECT * FROM late_events ORDER BY 1").fetchall(),
                db.execute(
                    "SELECT identity, payload, reason FROM dead_letter_events ORDER BY 1"
                ).fetchall(),
            ]
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=15)
            log.seek(0)
            output = log.read()
            if sys.exc_info()[0]:
                print(output)
        if crash and "Redelivered records:" not in output:
            raise RuntimeError(f"Redelivery not observed: {output}")
        rate = count / elapsed
        print(f"batch={batch} crash={crash} elapsed={elapsed:.3f}s throughput={rate:.1f}/s")
        return snapshot, rate


if __name__ == "__main__":
    prepare(FILE)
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

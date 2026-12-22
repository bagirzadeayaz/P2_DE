"""Prepare the local database and Kafka topic before replay starts."""

import os
from pathlib import Path

import psycopg
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from psycopg import sql


def connect() -> psycopg.Connection[tuple[object, ...]]:
    password = Path(os.environ["POSTGRES_PASSWORD_FILE"]).read_text().strip()
    return psycopg.connect(password=password, connect_timeout=10)


def migrate(directory: Path) -> None:
    with connect() as db:
        db.execute("SELECT pg_advisory_xact_lock(87001)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations "
            "(filename text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        for file in sorted(directory.glob("*.sql")):
            inserted = db.execute(
                "INSERT INTO schema_migrations (filename) VALUES (%s) "
                "ON CONFLICT DO NOTHING RETURNING filename",
                (file.name,),
            ).fetchone()
            if inserted:
                db.execute(sql.SQL(file.read_text(encoding="utf-8")))
                print(f"Applied {file.name}")


def ensure_topic() -> None:
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topic = NewTopic("trips", num_partitions=3, replication_factor=1)
    try:
        admin.create_topics([topic], request_timeout=30)["trips"].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    metadata = admin.list_topics(topic="trips", timeout=15).topics["trips"]
    if metadata.error or len(metadata.partitions) != 3:
        raise RuntimeError(f"Expected three trips partitions, got {metadata}")
    print("Topic trips is ready with three partitions")


if __name__ == "__main__":
    migrate(Path("sql"))
    ensure_topic()

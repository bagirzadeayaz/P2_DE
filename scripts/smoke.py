"""Exercise both services on a disposable topic without touching trip data."""

import os
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from taxiflow.adapters.bootstrap import connect

broker = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
admin = AdminClient(broker)
topic = f"smoke-{uuid4().hex}"
admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=30)[topic].result()
try:
    producer = Producer(broker)
    producer.produce(topic, key=b"161", value=b"4250")
    if producer.flush(30):
        raise RuntimeError("Kafka delivery timed out")
    consumer = Consumer({**broker, "group.id": topic, "enable.auto.commit": False})
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        message = consumer.poll(30)
        if message is None or message.error() or message.key() != b"161":
            raise RuntimeError(f"Unexpected Kafka response: {message}")
        with connect() as db:
            db.execute("SELECT zone_id FROM taxi_zones LIMIT 0")
            db.execute("CREATE TEMP TABLE smoke (fare_cents integer)")
            db.execute("INSERT INTO smoke VALUES (%s)", (int(message.value()),))
            if db.execute("SELECT fare_cents FROM smoke").fetchone() != (4250,):
                raise RuntimeError("Incorrect fare in PostgreSQL")
    finally:
        consumer.close()
finally:
    admin.delete_topics([topic], request_timeout=30)[topic].result()

print("Kafka to PostgreSQL smoke test passed")

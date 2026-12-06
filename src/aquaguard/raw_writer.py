import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from bson import Binary
from confluent_kafka import Consumer, KafkaException, TopicPartition
from pymongo import UpdateOne

from aquaguard.archive import archive
from aquaguard.telemetry import KAFKA_TOPIC, decode, event_second

READY = Path("/tmp/raw-writer.ready")


def document(message):
    raw = message.value()
    payload = decode(raw) if raw is not None else None
    header = dict(message.headers() or []).get("mqtt_topic")
    position = f"{message.topic()}:{message.partition()}:{message.offset()}"
    info = {
        "source": "live", "payload": Binary(raw) if raw is not None else None,
        "mqtt_topic": header.decode("utf-8", errors="replace") if header is not None else None,
        "kafka_topic": message.topic(), "kafka_partition": message.partition(),
        "kafka_offset": message.offset(),
        "kafka_key": Binary(message.key()) if message.key() is not None else None,
        "received_at": datetime.fromtimestamp(message.timestamp()[1] / 1000, timezone.utc),
    }
    if payload is not None:
        if isinstance(payload.get("run_id"), str):
            info["run_id"] = payload["run_id"]
        try:
            info["event_time"] = datetime.fromtimestamp(event_second(payload.get("timestamp")), timezone.utc)
        except (ValueError, OverflowError):
            pass
    return position, info


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    READY.unlink(missing_ok=True)
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": "aquaguard-mongo-raw",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    try:
        with archive() as (_, collection):
            consumer.subscribe([KAFKA_TOPIC])
            logging.info("Archiving %s to %s", KAFKA_TOPIC, collection.full_name)
            while True:
                messages = consumer.consume(num_messages=100, timeout=1.0)
                rows, offsets = [], {}
                for message in messages:
                    if message.error():
                        raise KafkaException(message.error())
                    position, info = document(message)
                    rows.append(UpdateOne({"_id": position}, {"$setOnInsert": info}, upsert=True))
                    offsets[(message.topic(), message.partition())] = message.offset() + 1
                if rows:
                    collection.bulk_write(rows, ordered=False)
                    committed = consumer.commit(
                        offsets=[TopicPartition(topic, partition, offset)
                                 for (topic, partition), offset in offsets.items()],
                        asynchronous=False,
                    )
                    for partition in committed:
                        if partition.error:
                            raise KafkaException(partition.error)
                READY.touch()
    finally:
        READY.unlink(missing_ok=True)
        consumer.close()


if __name__ == "__main__":
    main()

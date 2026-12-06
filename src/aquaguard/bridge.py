import logging
import os
from pathlib import Path

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

from aquaguard.telemetry import KAFKA_TOPIC, MQTT_PREFIX

READY = Path("/tmp/bridge.ready")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    READY.unlink(missing_ok=True)
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 5,
        "message.timeout.ms": 10000,
        "queue.buffering.max.messages": 5000,
    })
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2, client_id="aquaguard-bridge",
        clean_session=False, manual_ack=True,
    )

    def on_connect(client, _userdata, _flags, reason, _properties):
        if reason.is_failure:
            raise RuntimeError(f"MQTT connect: {reason}")
        client.subscribe(f"{MQTT_PREFIX}/+/+", qos=1)

    def on_subscribe(_client, _userdata, _mid, reasons, _properties):
        if any(reason.is_failure for reason in reasons):
            raise RuntimeError(f"MQTT subscribe: {reasons}")
        READY.touch()
        logging.info("Subscribed to %s/+/+", MQTT_PREFIX)

    def on_message(client, _userdata, message):
        def on_delivery(error, _record):
            if error:
                raise RuntimeError(f"Kafka failed to persist MQTT delivery {message.mid}: {error}")
            if client.ack(message.mid, message.qos) != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Failed to acknowledge MQTT delivery {message.mid}")

        _, _, machine, _ = message.topic.split("/")
        producer.produce(
            KAFKA_TOPIC, key=machine.encode(), value=message.payload,
            headers={"mqtt_topic": message.topic.encode()}, on_delivery=on_delivery,
        )

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.connect(os.environ.get("MQTT_HOST", "mqtt"), 1883)
    try:
        while True:
            if client.loop(timeout=0.1) != mqtt.MQTT_ERR_SUCCESS:
                raise ConnectionError("MQTT connection lost")
            producer.poll(0)
    finally:
        READY.unlink(missing_ok=True)
        client.disconnect()


if __name__ == "__main__":
    main()

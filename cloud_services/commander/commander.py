import os
import sys
import json
import time
import logging
import paho.mqtt.client as mqtt
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [COMMANDER]: %(message)s"
)
logger = logging.getLogger("CommanderService")

MQTT_BROKER_HOST = os.getenv("MQTT_BROKER_HOST", "localhost")
MQTT_BROKER_PORT = int(os.getenv("MQTT_BROKER_PORT", "1884"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

TOPICS = ["heatpump-commands", "alerts"]

def create_mqtt_client(client_id):
    try:
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    except AttributeError:
        return mqtt.Client(client_id=client_id)

def init_mqtt():
    client = create_mqtt_client("cloud_commander_service")
    while True:
        try:
            logger.info(f"Connecting to Cloud MQTT Broker at {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}...")
            client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
            client.loop_start()
            logger.info("Connected to Cloud MQTT Broker.")
            return client
        except Exception as e:
            logger.warning(f"Could not connect to MQTT: {e}. Retrying in 4s...")
            time.sleep(4)

def init_kafka_consumer():
    while True:
        try:
            logger.info(f"Connecting Kafka Consumer to {KAFKA_BOOTSTRAP_SERVERS} on topics {TOPICS}...")
            consumer = KafkaConsumer(
                *TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id="commander-service-group",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8", errors="replace")),
                key_deserializer=lambda k: k.decode("utf-8", errors="replace") if k else None
            )
            logger.info("Connected to Kafka Consumer successfully.")
            return consumer
        except NoBrokersAvailable:
            logger.warning("Kafka brokers not available yet. Retrying in 4s...")
            time.sleep(4)
        except Exception as e:
            logger.error(f"Error creating Kafka Consumer: {e}. Retrying in 4s...")
            time.sleep(4)

def main():
    mqtt_client = init_mqtt()
    kafka_consumer = init_kafka_consumer()

    logger.info("Commander service is listening for commands and alerts from Kafka...")
    try:
        for msg in kafka_consumer:
            topic = msg.topic
            data = msg.value
            key = msg.key

            if not isinstance(data, dict):
                logger.warning(f"Skipping non-dict message: {data}")
                continue

            # 1. Heatpump Actuation Commands
            if topic == "heatpump-commands":
                # Key: <user>/<room>
                user = data.get("user") or (key.split("/")[0] if key and "/" in key else None)
                room = data.get("room") or (key.split("/")[1] if key and "/" in key else None)
                status = data.get("status")

                if user and room and status is not None:
                    mqtt_topic = f"homes/{user}/commands/{room}"
                    payload = json.dumps({"status": int(status)})
                    mqtt_client.publish(mqtt_topic, payload)
                    logger.info(f"[COMMAND SENT] Topic='{mqtt_topic}' -> Payload='{payload}'")

            # 2. Alerts
            elif topic == "alerts":
                user = data.get("user") or (key.split("/")[0] if key and "/" in key else "all")
                mqtt_topic = f"homes/{user}/alerts"
                payload = json.dumps(data)
                mqtt_client.publish(mqtt_topic, payload)
                logger.warning(f"[ALERT SENT] Topic='{mqtt_topic}' -> Payload='{payload}'")

    except KeyboardInterrupt:
        logger.info("Commander service shutting down...")
    finally:
        kafka_consumer.close()
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        logger.info("Commander service stopped.")

if __name__ == "__main__":
    main()

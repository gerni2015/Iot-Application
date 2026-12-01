import os
import sys
import json
import time
import logging
import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [INGESTOR]: %(message)s"
)
logger = logging.getLogger("Ingestor")

MQTT_BROKER_HOST = os.getenv("MQTT_BROKER_HOST", "localhost")
MQTT_BROKER_PORT = int(os.getenv("MQTT_BROKER_PORT", "1884"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

RAW_READINGS_TOPIC = os.getenv("RAW_READINGS_TOPIC", "raw-readings")
USER_SETTINGS_TOPIC = os.getenv("USER_SETTINGS_TOPIC", "user-settings")

logger.info(f"Connecting to MQTT: {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}")
logger.info(f"Connecting to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

# Helper for paho-mqtt backwards compatibility
def create_mqtt_client(client_id):
    try:
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    except AttributeError:
        return mqtt.Client(client_id=client_id)

def init_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5
            )
            logger.info("Successfully connected to Kafka.")
            return producer
        except NoBrokersAvailable:
            logger.warning("Kafka brokers not yet available. Retrying in 4s...")
            time.sleep(4)
        except Exception as e:
            logger.error(f"Error creating Kafka producer: {e}. Retrying in 4s...")
            time.sleep(4)

producer = init_kafka_producer()

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info("Connected to Cloud MQTT Broker.")
        client.subscribe("homes/+/readings/+")
        client.subscribe("homes/+/settings")
        logger.info("Subscribed to MQTT topics: homes/+/readings/+, homes/+/settings")
    else:
        logger.error(f"Failed to connect to Cloud MQTT, rc={rc}")

def on_message(client, userdata, message):
    topic = message.topic
    raw_payload = message.payload.decode("utf-8", errors="replace")
    
    parts = topic.split("/")
    # Pattern: homes/{user}/readings/{room}
    if len(parts) == 4 and parts[0] == "homes" and parts[2] == "readings":
        user = parts[1]
        room = parts[3]
        key = f"{user}/{room}"
        
        try:
            data = json.loads(raw_payload)
            # Standardize payload structure while keeping original data
            payload = {
                "user": user,
                "room": room,
                "timestamp": data.get("timestamp"),
                "value": float(data.get("value"))
            }
            future = producer.send(RAW_READINGS_TOPIC, key=key, value=payload)
            logger.debug(f"[INGEST READINGS] Key='{key}' -> Topic='{RAW_READINGS_TOPIC}': {payload}")
        except Exception as e:
            # Must not stop if malformed message received (per P2/Ingestor requirement)
            logger.warning(f"Malformed reading message skipped on topic '{topic}': {raw_payload}. Error: {e}")

    # Pattern: homes/{user}/settings
    elif len(parts) == 3 and parts[0] == "homes" and parts[2] == "settings":
        user = parts[1]
        key = user
        
        try:
            data = json.loads(raw_payload)
            payload = {
                "user": user,
                "mode": data.get("mode", "comfort"),
                "min": float(data.get("min", 20.0)),
                "max": float(data.get("max", 25.0)),
                "timestamp": data.get("timestamp")
            }
            future = producer.send(USER_SETTINGS_TOPIC, key=key, value=payload)
            logger.info(f"[INGEST SETTINGS] Key='{key}' -> Topic='{USER_SETTINGS_TOPIC}': {payload}")
        except Exception as e:
            logger.warning(f"Malformed settings message skipped on topic '{topic}': {raw_payload}. Error: {e}")

def main():
    mqtt_client = create_mqtt_client("cloud_ingestor_service")
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    
    while True:
        try:
            logger.info(f"Connecting to MQTT Broker at {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}...")
            mqtt_client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
            break
        except Exception as e:
            logger.warning(f"MQTT connect failed: {e}. Retrying in 3s...")
            time.sleep(3)
            
    mqtt_client.loop_start()
    logger.info("Ingestor service running. Forwarding MQTT -> Kafka...")
    
    try:
        while True:
            producer.flush(timeout=2)
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down Ingestor...")
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        producer.flush()
        producer.close()
        logger.info("Ingestor stopped.")

if __name__ == "__main__":
    main()

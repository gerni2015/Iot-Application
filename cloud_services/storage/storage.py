import os
import sys
import json
import time
import logging
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [STORAGE]: %(message)s"
)
logger = logging.getLogger("StorageService")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "admin-super-secret-token")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "iot_platform")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "iot_bucket")

TOPICS = [
    "raw-readings",
    "clean-readings",
    "home-stats",
    "energy-bill",
    "alerts",
    "leaderboard"
]

def init_influx_client():
    while True:
        try:
            logger.info(f"Connecting to InfluxDB at {INFLUXDB_URL}...")
            client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
            # Health check
            health = client.health()
            if health.status == "pass":
                logger.info(f"Connected to InfluxDB successfully: {health.message or 'Ready'}")
                return client
            else:
                logger.warning(f"InfluxDB health status: {health.status}. Retrying in 4s...")
        except Exception as e:
            logger.warning(f"InfluxDB not available yet: {e}. Retrying in 4s...")
        time.sleep(4)

def init_kafka_consumer():
    while True:
        try:
            logger.info(f"Connecting Kafka Consumer to {KAFKA_BOOTSTRAP_SERVERS} on topics {TOPICS}...")
            consumer = KafkaConsumer(
                *TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id="storage-service-group",
                auto_offset_reset="earliest",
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

def parse_iso_time(ts_str):
    if not ts_str:
        return datetime.utcnow()
    try:
        # Standard ISO format: 2026-10-29T21:30:00.000
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except Exception:
        return datetime.utcnow()

def main():
    influx_client = init_influx_client()
    write_api = influx_client.write_api(write_options=SYNCHRONOUS)
    kafka_consumer = init_kafka_consumer()

    logger.info("Storage service is actively consuming and persisting to InfluxDB...")
    try:
        for msg in kafka_consumer:
            topic = msg.topic
            data = msg.value
            key = msg.key

            if not isinstance(data, dict):
                logger.warning(f"Skipping non-dict message on topic '{topic}': {data}")
                continue

            point = None

            # 1. P1: Raw Readings
            if topic == "raw-readings":
                user = data.get("user") or (key.split("/")[0] if key and "/" in key else "unknown")
                room = data.get("room") or (key.split("/")[1] if key and "/" in key else "unknown")
                val = data.get("value")
                ts = parse_iso_time(data.get("timestamp"))

                if val is not None:
                    point = Point("raw_readings") \
                        .tag("user", str(user)) \
                        .tag("room", str(room)) \
                        .field("temperature", float(val)) \
                        .time(ts, WritePrecision.MS)

            # 2. P2: Clean Readings
            elif topic == "clean-readings":
                user = data.get("user") or (key.split("/")[0] if key and "/" in key else "unknown")
                room = data.get("room") or (key.split("/")[1] if key and "/" in key else "unknown")
                val = data.get("value")
                ts = parse_iso_time(data.get("timestamp"))

                if val is not None:
                    point = Point("clean_readings") \
                        .tag("user", str(user)) \
                        .tag("room", str(room)) \
                        .field("temperature", float(val)) \
                        .time(ts, WritePrecision.MS)

            # 3. P5: Home Statistics
            elif topic == "home-stats":
                user = data.get("user") or key or "unknown"
                ts = parse_iso_time(data.get("window_end") or data.get("timestamp"))
                point = Point("home_stats") \
                    .tag("user", str(user)) \
                    .field("mean", float(data.get("mean", 0.0))) \
                    .field("min", float(data.get("min", 0.0))) \
                    .field("max", float(data.get("max", 0.0))) \
                    .time(ts, WritePrecision.MS)

            # 4. P6: Energy Bill
            elif topic == "energy-bill":
                user = data.get("user") or key or "unknown"
                ts = parse_iso_time(data.get("timestamp"))
                point = Point("energy_bill") \
                    .tag("user", str(user)) \
                    .field("cost_euros", float(data.get("cost", 0.0))) \
                    .field("energy_kwh", float(data.get("energy_kwh", 0.0))) \
                    .field("active_minutes", int(data.get("active_minutes", 0))) \
                    .time(ts, WritePrecision.MS)

            # 5. P7: Alerts
            elif topic == "alerts":
                user = data.get("user") or "all"
                alert_type = data.get("type", "general")
                room = data.get("room", "all")
                ts = parse_iso_time(data.get("timestamp"))
                point = Point("alerts") \
                    .tag("user", str(user)) \
                    .tag("room", str(room)) \
                    .tag("type", str(alert_type)) \
                    .field("message", str(data.get("message", ""))) \
                    .field("count", 1) \
                    .time(ts, WritePrecision.MS)

            # 6. P8: Leaderboard
            elif topic == "leaderboard":
                user = data.get("user") or key or "unknown"
                ts = parse_iso_time(data.get("timestamp"))
                point = Point("leaderboard") \
                    .tag("user", str(user)) \
                    .field("energy_rank", int(data.get("rank_energy", 0))) \
                    .field("energy_cost", float(data.get("energy_cost", 0.0))) \
                    .field("comfort_percent", float(data.get("comfort_percent", 0.0))) \
                    .time(ts, WritePrecision.MS)

            if point:
                try:
                    write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=point)
                    logger.debug(f"[PERSISTED to InfluxDB] Topic={topic}, Point={point.to_line_protocol()}")
                except Exception as we:
                    logger.error(f"Error writing to InfluxDB: {we}")

    except KeyboardInterrupt:
        logger.info("Storage service stopping...")
    finally:
        kafka_consumer.close()
        write_api.close()
        influx_client.close()
        logger.info("Storage service stopped.")

if __name__ == "__main__":
    main()

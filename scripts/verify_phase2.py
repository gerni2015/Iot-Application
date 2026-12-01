import os
import sys
import json
import time

def verify_influx_measurements():
    print("\n--- 1. Querying InfluxDB Measurements ---")
    try:
        from influxdb_client import InfluxDBClient
        url = os.getenv("INFLUXDB_URL", "http://localhost:8086")
        token = os.getenv("INFLUXDB_TOKEN", "admin-super-secret-token")
        org = os.getenv("INFLUXDB_ORG", "iot_platform")
        bucket = os.getenv("INFLUXDB_BUCKET", "iot_bucket")

        client = InfluxDBClient(url=url, token=token, org=org, timeout=5000)
        query_api = client.query_api()

        measurements = [
            ("raw_readings", "P1 Raw Readings"),
            ("clean_readings", "P2 Clean Readings (100.0 filtered)"),
            ("home_stats", "P5 Home Statistics (1m windows)"),
            ("energy_bill", "P6 Energy Bills"),
            ("alerts", "P7 Alerts (Safe range, Dead sensor, Maintenance)"),
            ("leaderboard", "P8 Neighbourhood Leaderboard")
        ]

        for m_name, desc in measurements:
            query = f'''
            from(bucket: "{bucket}")
              |> range(start: -30m)
              |> filter(fn: (r) => r._measurement == "{m_name}")
              |> limit(n: 3)
            '''
            tables = query_api.query(query, org=org)
            count = 0
            print(f"\n[Measurement: {m_name}] ({desc}):")
            for table in tables:
                for record in table.records:
                    count += 1
                    field = record.get_field()
                    val = record.get_value()
                    user = record.values.get("user")
                    room = record.values.get("room")
                    print(f"  [{record.get_time()}] user={user}, room={room}, {field}={val}")
            if count == 0:
                print(f"  (No records found yet for '{m_name}')")

        client.close()
    except Exception as e:
        print(f"InfluxDB check error: {e}")

def verify_kafka_topics():
    print("\n--- 2. Inspecting Kafka Project Topics ---")
    try:
        from kafka import KafkaConsumer
        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers.split(","))
        topics = consumer.topics()
        expected = [
            "raw-readings",
            "clean-readings",
            "user-settings",
            "heatpump-commands",
            "home-stats",
            "energy-bill",
            "alerts",
            "leaderboard"
        ]
        print(f"Cluster topics found: {len(topics)}")
        for t in expected:
            status = "FOUND" if t in topics else "MISSING"
            print(f"  [{status}] {t}")
        consumer.close()
    except Exception as e:
        print(f"Kafka check error: {e}")

def main():
    print("========================================")
    print("   Phase 2 System Verification Script   ")
    print("========================================")
    verify_kafka_topics()
    verify_influx_measurements()
    print("\nVerification check complete.")

if __name__ == "__main__":
    main()

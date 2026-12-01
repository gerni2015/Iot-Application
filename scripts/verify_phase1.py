import os
import sys
import json
import time

def test_influxdb():
    print("\n--- 1. Testing InfluxDB ---")
    try:
        from influxdb_client import InfluxDBClient
        url = os.getenv("INFLUXDB_URL", "http://localhost:8086")
        token = os.getenv("INFLUXDB_TOKEN", "admin-super-secret-token")
        org = os.getenv("INFLUXDB_ORG", "iot_platform")
        bucket = os.getenv("INFLUXDB_BUCKET", "iot_bucket")

        client = InfluxDBClient(url=url, token=token, org=org, timeout=5000)
        health = client.health()
        print(f"InfluxDB Health: {health.status} ({health.message})")

        query_api = client.query_api()
        query = f'''
        from(bucket: "{bucket}")
          |> range(start: -15m)
          |> filter(fn: (r) => r._measurement == "raw_readings")
          |> limit(n: 5)
        '''
        tables = query_api.query(query, org=org)
        count = 0
        print("Sample points from measurement 'raw_readings':")
        for table in tables:
            for record in table.records:
                count += 1
                print(f"  [{record.get_time()}] user={record.values.get('user')}, room={record.values.get('room')}, temp={record.get_value()}")
        if count == 0:
            print("  (No points found yet. Ensure gateway and sensors are actively running.)")
        else:
            print(f"Total sample records retrieved: {count}")
        client.close()
    except Exception as e:
        print(f"InfluxDB check error: {e}")

def test_kafka():
    print("\n--- 2. Testing Kafka Topics ---")
    try:
        from kafka import KafkaConsumer
        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers.split(","))
        topics = consumer.topics()
        print("Available Kafka Topics:")
        for t in sorted(topics):
            print(f"  - {t}")
        consumer.close()
    except Exception as e:
        print(f"Kafka check error: {e}")

def main():
    print("========================================")
    print("   Phase 1 System Verification Script   ")
    print("========================================")
    test_kafka()
    test_influxdb()
    print("\nVerification check finished.")

if __name__ == "__main__":
    main()

import os
import sys
import time
import subprocess

def check_consumer_lag():
    print("=" * 80)
    print("      KAFKA STREAMS CONSUMER LAG MONITOR (Application: iot-cloud-streams-app)")
    print("=" * 80)
    
    cmd = [
        "docker", "exec", "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "kafka:9092",
        "--describe",
        "--group", "iot-cloud-streams-app"
    ]
    
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            print(result.stdout)
        else:
            print(f"Command returned code {result.returncode}:")
            print(result.stderr)
    except Exception as e:
        print(f"Could not query consumer group via docker: {e}")
        print("You can manually run inside the kafka container:")
        print("  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iot-cloud-streams-app")

def main():
    interval = 3
    if len(sys.argv) > 1:
        try:
            interval = int(sys.argv[1])
        except ValueError:
            pass

    print(f"Monitoring consumer lag every {interval}s. Press Ctrl+C to stop...\n")
    try:
        while True:
            check_consumer_lag()
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nMonitoring stopped.")

if __name__ == "__main__":
    main()

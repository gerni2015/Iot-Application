# IoT Application - Distributed Cloud & Edge Architecture

This repository implements an end-to-end distributed IoT platform designed to gather, clean, aggregate, analyze, and actuate climate and comfort controls across contracted homes at a **1:60 simulation scale** ($1\text{ second real-world} = 1\text{ minute simulated}$).

---

## Architecture Overview

```
                                [Edge Home(s)]
   [Room Sensors]  <-- MQTT (1883) -->  [Home Gateway]
                                              |
                                     Public MQTT (1884/1883)
                                              v
                                    [Cloud MQTT Broker]
                                         /         \
                 homes/{user}/readings  /           \  homes/{user}/commands
                 homes/{user}/settings /             \  homes/{user}/alerts
                                      v               v
                             [Ingestor Service]   [Commander Service]
                                      |                   ^
                      raw-readings    |                   | heatpump-commands
                      user-settings   v                   | alerts
                           [Apache Kafka (KRaft Cluster)]
                                      |                   ^
                                      |                   |
                                      v                   |
                         [Kafka Streams Application (Java)]
                               (Pipelines P2 - P8)
                                      |
         raw-readings, clean-readings | home-stats, energy-bill, alerts, leaderboard
                                      v
                              [Storage Service]
                                      |
                                      v
                             [InfluxDB (v2.7)]
                                (Port 8086)
```

---

## Phase 1 Deliverables Summary

1. **Edge Gateway** (`gateway/gateway.py`):
   * Bridges local home sensor readings (`room1/temperature`, etc.) to the cloud MQTT broker (`homes/{user}/readings/{room}`).
   * Listens for cloud actuation commands (`homes/{user}/commands/{room}`) and translates them into local device actuation (`{room}/heatpump`).
   * Forwards user comfort settings changes to the cloud.

2. **Cloud Infrastructure** (`infrastructure/docker-compose.yml`):
   * **Kafka with KRaft** (`apache/kafka:3.7.0`): ZooKeeper-less modern Kafka cluster configured with 3 partitions per topic for horizontal scalability.
   * **Automatic Topic Initializer** (`init-kafka`): Automatically sets up required topics with proper partition counts and compaction policies (`user-settings` configured with `cleanup.policy=compact`).
   * **InfluxDB 2.7** (`influxdb:2.7-alpine`): Time-series database pre-configured with organization `iot_platform`, bucket `iot_bucket`, and authentication token.
   * **Cloud MQTT Broker** (`eclipse-mosquitto:2.0`): Public cloud message broker listening on port 1884 on the host (1883 in `global_net`).

3. **Cloud Ingestor Service** (`cloud_services/ingestor/`):
   * Subscribes to Cloud MQTT topics `homes/+/readings/+` and `homes/+/settings`.
   * Publishes readings to Kafka topic `raw-readings` keyed by `<user>/<room>`.
   * Publishes settings to Kafka topic `user-settings` keyed by `<user>`.
   * Resilient to malformed inputs without crashing.

4. **Storage Service - Pipeline P1** (`cloud_services/storage/`):
   * Consumes directly from Kafka topic `raw-readings` and writes raw data points to InfluxDB measurement `raw_readings`.
   * Extensible architecture pre-wired to persist clean readings, home statistics, energy bills, alerts, and leaderboards.

---

## Key Design Decisions & Report Justifications

### 1. Partition Key Strategy: `<user>/<room>`
* **Causal Ordering**: In Kafka, messages with the same key are guaranteed to land on the same partition and are consumed strictly in FIFO order. Keying by `<user>/<room>` guarantees that all temperature readings for an individual room arrive sequentially without race conditions.
* **Stateful Actuation & Backpressure Partitioning**: Pipeline P4 (Actuation) and P2 (Sensor Health) maintain state per sensor/room. By keying on `<user>/<room>`, state stores can be partitioned across parallel stream tasks without cross-partition coordination.
* **Scalability**: Allows horizontal scaling across partitions (3 partitions in current setup, scalable to $N$) across multiple Kafka Streams threads or instances.

### 2. Compacted Topic: `user-settings`
* The `user-settings` topic uses `cleanup.policy=compact`. Kafka retains the latest message for each key (`<user>`) indefinitely while cleaning older superseded settings, allowing the Kafka Streams `KTable` to restore state instantaneously upon restart.

### 3. InfluxDB Data Model
* **Measurement**: `raw_readings`
* **Tags (Indexed)**: `user` (e.g. `user1`), `room` (e.g. `room1`)
* **Fields**: `temperature` (float)
* **Timestamp**: Preserves simulated event timestamp at millisecond precision.

---

## Quick Start Guide

### Step 1: Ensure Docker Desktop is Running
Make sure Docker Desktop is launched and the Docker engine is running.

### Step 2: Create the Shared Docker Network
```powershell
docker network create global_net
```

### Step 3: Start Cloud Infrastructure & Cloud Services
```powershell
docker compose -f infrastructure/docker-compose.yml up --build -d
```
Verify all cloud containers are healthy:
```powershell
docker ps
```
The following containers will be running:
* `cloud_mqtt` (Port 1884)
* `kafka` (Port 9092 internal, 29092 external)
* `influxdb` (Port 8086)
* `cloud_ingestor`
* `cloud_storage`
* `cloud_commander`
* `kafka_streams_app` (Single Java topology hosting P2 through P8)

### Step 4: Start Home Simulator & Gateway
In a separate terminal or background:
```powershell
docker compose -f user/docker-compose.yml --project-name home1 up --build -d
```
This starts:
* Home Mosquitto (Port 1883)
* 5 room temperature sensors (`room1`, `room2`, `room3`, `living_room`, `office`)
* Home Gateway bridging data to `cloud_mqtt`

### Step 5: Verify Data Streams & Pipelines
Run the automated verification scripts:
```powershell
# Verify Phase 1 (Ingestion & P1 Raw storage)
python scripts/verify_phase1.py

# Verify Phase 2 (P2 Clean, P4 Actuation, P5 Stats, P6 Bills, P7 Alerts, P8 Leaderboard)
python scripts/verify_phase2.py
```

---

## Phase 3 Operations & Experiments

### 1. Backpressure, Scaling & Fault Tolerance Experiment
1. **Inject Slow Actuation Delay**:
   Set `SIMULATE_SLOW_ACTUATION_MS: 500` in `infrastructure/docker-compose.yml` and restart the service.
2. **Observe Consumer Lag**:
   Run the lag monitor:
   ```powershell
   python scripts/monitor_lag.py
   ```
   Observe consumer lag increasing as the single thread cannot process 5 incoming messages/sec.
3. **Resolve via Scaling**:
   * **Vertical Scaling**: Set `NUM_STREAM_THREADS=3` in `infrastructure/docker-compose.yml`.
   * **Horizontal Scaling**: Scale the container instances:
     ```powershell
     docker compose -f infrastructure/docker-compose.yml up --scale kafka_streams_app=2 -d
     ```
   * Observe lag drop to 0 as tasks are distributed.
4. **Fault Tolerance & State Recovery**:
   Stop one instance (`docker stop <instance_1>`). Observe the other instance trigger cooperative rebalancing, reload state stores from changelog topics, and seamlessly continue processing without data loss.

### 2. Minikube Kubernetes Deployment
Deploy the entire cloud platform to Minikube:
```powershell
# Windows
.\scripts\deploy_minikube.ps1

# Linux / macOS
chmod +x ./scripts/deploy_minikube.sh
./scripts/deploy_minikube.sh
```
Check status:
```powershell
kubectl get pods -n iot-cloud -w
```
Open InfluxDB UI in browser:
```powershell
minikube service influxdb -n iot-cloud
```


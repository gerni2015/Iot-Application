# Project Report: Distributed IoT Platform for Remote Home Climate & Comfort Control

**Course Project 01** — Distributed Applications  
**Simulation Scale**: 1:60 ($1\text{ second real-time} = 1\text{ minute simulated time}$)  
**Authors**: [Student 1 & Student 2]  
**Time Spent**: ~25 Hours  

---

## 1. System Architecture & Component Descriptions

The platform is divided into two primary zones: **Edge (User Homes)** and **Cloud Services**, interconnected via public and local MQTT brokers and Apache Kafka.

```
+-------------------------------------------------------------------------------+
|                                EDGE ZONE (Home)                               |
|                                                                               |
|  [Room Sensors: 1..5]  <--- MQTT (1883) --->  [Home Gateway (gateway.py)]     |
+-------------------------------------------------------|-----------------------+
                                                        |
                                              Public MQTT (1884/1883)
                                                        |
+-------------------------------------------------------v-----------------------+
|                               CLOUD ZONE                                      |
|                                                                               |
|                            [Cloud MQTT Broker]                                |
|                               /             \                                 |
|      homes/{user}/readings   /               \  homes/{user}/commands         |
|      homes/{user}/settings  /                 \  homes/{user}/alerts          |
|                            v                   v                              |
|                   [Ingestor Service]   [Commander Service]                    |
|                            |                   ^                              |
|            raw-readings    |                   | heatpump-commands, alerts    |
|            user-settings   v                   |                              |
|                      [Apache Kafka KRaft Cluster]                             |
|                            |                   ^                              |
|                            v                   |                              |
|                   [Single Kafka Streams Java Application]                     |
|                   (Pipelines P2, P3, P4, P5, P6, P7, P8)                      |
|                            |                                                  |
|                            | raw-readings, clean-readings, home-stats,        |
|                            | energy-bill, alerts, leaderboard                 |
|                            v                                                  |
|                   [Storage Service] ---> [InfluxDB v2.7 Database]             |
+-------------------------------------------------------------------------------+
```

### Component Breakdown
1. **IoT Room Temperature Sensors (`user/sensor_temperature`)**:
   * Simulates room temperature with heat pump dynamics.
   * Emits readings at 1-second intervals (`{"timestamp": "<iso>", "value": <float>}`).
   * Injects 20% random outlier errors with `value = 100.0`.
   * Listens on `{room}/heatpump` for actuation signals (`{"status": 1}` or `{"status": 0}`).
2. **Home Gateway (`gateway/gateway.py`)**:
   * Installed at the edge in each customer home.
   * Connects to the local home MQTT broker (`1883`) and bridges sensor telemetry uplink to the Cloud MQTT broker on `homes/{user}/readings/{room}`.
   * Subscribes to Cloud MQTT downlink topics (`homes/{user}/commands/{room}` and `homes/{user}/alerts`) and translates cloud decisions into local device actuations.
3. **Cloud MQTT Broker (`infrastructure/mosquitto_cloud.conf`)**:
   * Central broker handling edge-to-cloud bidirectional communication.
4. **Cloud Ingestor Service (`cloud_services/ingestor/`)**:
   * Subscribes to `homes/+/readings/+` and `homes/+/settings`.
   * Serializes telemetry to Kafka topic `raw-readings` keyed by `<user>/<room>`.
   * Serializes settings to Kafka topic `user-settings` keyed by `<user>`.
   * Built with resilient error handling that discards malformed packets without stopping.
5. **Kafka KRaft Broker (`infrastructure/docker-compose.yml`)**:
   * High-throughput distributed log in KRaft mode (ZooKeeper-less).
   * Topics configured with 3 partitions to allow seamless multi-threaded and multi-instance scaling.
6. **Kafka Streams Application (`kafka_streams_app/`)**:
   * A **single Java application** (one `application.id`, one topology) hosting pipelines P2 through P8.
7. **Cloud Storage Service (`cloud_services/storage/`)**:
   * High-throughput consumer ingesting raw readings (P1), clean readings (P2), home stats (P5), energy bills (P6), alerts (P7), and leaderboards (P8) into InfluxDB.
8. **Cloud Commander Service (`cloud_services/commander/`)**:
   * Subscribes to `heatpump-commands` and `alerts` from Kafka and publishes to Cloud MQTT for delivery to home gateways.
9. **InfluxDB Time-Series Database (`influxdb:2.7-alpine`)**:
   * High-performance persistence layer for audit, analytics, and visualization.

---

## 2. Key Design Decisions & Data Models

### 2.1 Message Key Strategy: `<user>/<room>`
* **Causal Ordering**: Kafka guarantees total order per partition based on message key hash. Keying readings by `<user>/<room>` ensures that all events for a given room arrive sequentially without race conditions.
* **Stateful Actuation & Isolation**: Actuation (P4) and Sensor Health (P2) maintain state per sensor/room. Keying by `<user>/<room>` maps all state for that room to the exact same stream task and partition, avoiding cross-task locks or external coordination.

### 2.2 Compacted Topic: `user-settings`
* The `user-settings` topic is configured with `cleanup.policy=compact`.
* Kafka preserves the latest value for each key (`<user>`) while deleting obsolete versions during log compaction.
* Enables the Kafka Streams `KTable` (`user-settings-store`) to instantly recover its full in-memory cache upon failover or restart with minimal recovery time.

### 2.3 Time-Series Data Model (InfluxDB)

| Measurement | Tags (Indexed) | Fields | Precision | Description |
| :--- | :--- | :--- | :--- | :--- |
| `raw_readings` | `user`, `room` | `temperature` (float) | ms | Raw sensor intake directly from P1 |
| `clean_readings` | `user`, `room` | `temperature` (float) | ms | Clean readings after P2 filtering (100.0 removed) |
| `home_stats` | `user` | `mean`, `min`, `max` (float) | ms | Hourly simulated stats aggregated by home (1 min real) |
| `energy_bill` | `user` | `cost_euros`, `energy_kwh`, `active_minutes` | ms | Daily bill per home computed with tiered tariff |
| `alerts` | `user`, `room`, `type` | `message` (string) | ms | Notifications: safe range, dead sensor, maintenance |
| `leaderboard` | `user` | `energy_rank`, `energy_cost`, `comfort_percent` | ms | Daily platform-wide ranking |

---

## 3. Kafka Streams Application Topology Description

The Kafka Streams application implements a single, unified topology containing **4 sub-topologies**, **6 persistent state stores**, and **3 internal repartition topics**.

```
Topologies:
   Sub-topology: 0
    Source: KSTREAM-SOURCE-0000000011 (topics: [KSTREAM-KEY-SELECT-0000000008-repartition])
      --> KSTREAM-JOIN-0000000012
    Processor: KSTREAM-JOIN-0000000012 (stores: [user-settings-store])
      --> KSTREAM-KEY-SELECT-0000000013
      <-- KSTREAM-SOURCE-0000000011
    Processor: KSTREAM-KEY-SELECT-0000000013 (stores: [])
      --> KSTREAM-PROCESSOR-0000000023, KSTREAM-PROCESSOR-0000000014
      <-- KSTREAM-JOIN-0000000012
    Processor: KSTREAM-PROCESSOR-0000000023 (stores: [daily-energy-store, heatpump-state-store])
      --> KSTREAM-KEY-SELECT-0000000025, KSTREAM-SINK-0000000024
      <-- KSTREAM-KEY-SELECT-0000000013
    Processor: KSTREAM-KEY-SELECT-0000000025 (stores: [])
      --> leaderboard-ranking-store-repartition-filter
      <-- KSTREAM-PROCESSOR-0000000023
    Processor: KSTREAM-PROCESSOR-0000000014 (stores: [heatpump-state-store])
      --> KSTREAM-SINK-0000000015
      <-- KSTREAM-KEY-SELECT-0000000013
    Source: KSTREAM-SOURCE-0000000000 (topics: [user-settings])
      --> KTABLE-SOURCE-0000000001
    Processor: leaderboard-ranking-store-repartition-filter (stores: [])
      --> leaderboard-ranking-store-repartition-sink
      <-- KSTREAM-KEY-SELECT-0000000025
    Sink: KSTREAM-SINK-0000000015 (topic: heatpump-commands)
      <-- KSTREAM-PROCESSOR-0000000014
    Sink: KSTREAM-SINK-0000000024 (topic: energy-bill)
      <-- KSTREAM-PROCESSOR-0000000023
    Processor: KTABLE-SOURCE-0000000001 (stores: [user-settings-store])
      --> none
      <-- KSTREAM-SOURCE-0000000000
    Sink: leaderboard-ranking-store-repartition-sink (topic: leaderboard-ranking-store-repartition)
      <-- leaderboard-ranking-store-repartition-filter

  Sub-topology: 1
    Source: KSTREAM-SOURCE-0000000002 (topics: [raw-readings])
      --> KSTREAM-FILTER-0000000003, KSTREAM-PROCESSOR-0000000006
    Processor: KSTREAM-FILTER-0000000003 (stores: [])
      --> KSTREAM-MAPVALUES-0000000004
      <-- KSTREAM-SOURCE-0000000002
    Processor: KSTREAM-MAPVALUES-0000000004 (stores: [])
      --> KSTREAM-KEY-SELECT-0000000008, KSTREAM-SINK-0000000005
      <-- KSTREAM-FILTER-0000000003
    Processor: KSTREAM-KEY-SELECT-0000000008 (stores: [])
      --> KSTREAM-FILTER-0000000010, home-stats-window-store-repartition-filter
      <-- KSTREAM-MAPVALUES-0000000004
    Processor: KSTREAM-FILTER-0000000010 (stores: [])
      --> KSTREAM-SINK-0000000009
      <-- KSTREAM-KEY-SELECT-0000000008
    Processor: KSTREAM-PROCESSOR-0000000006 (stores: [sensor-health-store, sensor-last-seen-store])
      --> KSTREAM-SINK-0000000007
      <-- KSTREAM-SOURCE-0000000002
    Processor: home-stats-window-store-repartition-filter (stores: [])
      --> home-stats-window-store-repartition-sink
      <-- KSTREAM-KEY-SELECT-0000000008
    Sink: KSTREAM-SINK-0000000005 (topic: clean-readings)
      <-- KSTREAM-MAPVALUES-0000000004
    Sink: KSTREAM-SINK-0000000007 (topic: alerts)
      <-- KSTREAM-PROCESSOR-0000000006
    Sink: KSTREAM-SINK-0000000009 (topic: KSTREAM-KEY-SELECT-0000000008-repartition)
      <-- KSTREAM-FILTER-0000000010
    Sink: home-stats-window-store-repartition-sink (topic: home-stats-window-store-repartition)
      <-- home-stats-window-store-repartition-filter

  Sub-topology: 2
    Source: home-stats-window-store-repartition-source (topics: [home-stats-window-store-repartition])
      --> KSTREAM-AGGREGATE-0000000016
    Processor: KSTREAM-AGGREGATE-0000000016 (stores: [home-stats-window-store])
      --> KTABLE-TOSTREAM-0000000020
      <-- home-stats-window-store-repartition-source
    Processor: KTABLE-TOSTREAM-0000000020 (stores: [])
      --> KSTREAM-MAP-0000000021
      <-- KSTREAM-AGGREGATE-0000000016
    Processor: KSTREAM-MAP-0000000021 (stores: [])
      --> KSTREAM-SINK-0000000022
      <-- KTABLE-TOSTREAM-0000000020
    Sink: KSTREAM-SINK-0000000022 (topic: home-stats)
      <-- KSTREAM-MAP-0000000021

  Sub-topology: 3
    Source: leaderboard-ranking-store-repartition-source (topics: [leaderboard-ranking-store-repartition])
      --> KSTREAM-AGGREGATE-0000000026
    Processor: KSTREAM-AGGREGATE-0000000026 (stores: [leaderboard-ranking-store])
      --> KTABLE-TOSTREAM-0000000030
      <-- leaderboard-ranking-store-repartition-source
    Processor: KTABLE-TOSTREAM-0000000030 (stores: [])
      --> KSTREAM-FLATMAP-0000000031
      <-- KSTREAM-AGGREGATE-0000000026
    Processor: KSTREAM-FLATMAP-0000000031 (stores: [])
      --> KSTREAM-SINK-0000000032
      <-- KTABLE-TOSTREAM-0000000030
    Sink: KSTREAM-SINK-0000000032 (topic: leaderboard)
      <-- KSTREAM-FLATMAP-0000000031
```

### 3.1 Sub-topologies Summary
1. **Sub-topology 0 (Actuation & Energy Accounting)**:
   * Consumes repartitioned clean readings and user settings.
   * Performs the Stream-Table join with `user-settings-store`.
   * Evaluates `ActuationProcessor` using `heatpump-state-store` and emits state transitions to `heatpump-commands`.
   * Evaluates `EnergyBillProcessor` using `daily-energy-store` and emits daily bills to `energy-bill`.
2. **Sub-topology 1 (Intake, Ingestion Filter & Safety/Health Alerts)**:
   * Consumes `raw-readings`.
   * Filters out `100.0` outlier errors and forwards clean data to `clean-readings`.
   * Executes `DeadSensorAndHealthProcessor`: detects dead sensors (via 10s punctuation over `sensor-last-seen-store`) and error thresholds over `sensor-health-store`.
   * Splits into repartition sinks for downstream home aggregation.
3. **Sub-topology 2 (Windowed Home Statistics)**:
   * Aggregates readings grouped by `<user>` over 1-minute tumbling windows into `home-stats-window-store`.
   * Emits hourly summary statistics (mean, min, max) to `home-stats`.
4. **Sub-topology 3 (Neighbourhood Leaderboard)**:
   * Consumes repartitioned energy bills, aggregates across all users into `leaderboard-ranking-store`.
   * Computes energy cost ranking and comfort percentage and publishes to `leaderboard`.

### 3.2 Number of Active Tasks
Because topics are configured with **3 partitions**, Kafka Streams creates:
$$\text{Total Tasks} = 4 \text{ Sub-topologies} \times 3 \text{ Partitions} = 12 \text{ Tasks}$$
* Partition Tasks: `0_0`, `0_1`, `0_2`, `1_0`, `1_1`, `1_2`, `2_0`, `2_1`, `2_2`, `3_0`, `3_1`, `3_2`.
* These tasks can be distributed freely across any number of stream threads and independent container instances.

---

## 4. Scalability Analysis of Pipeline P8 (Neighbourhood Leaderboard)

Pipeline P8 requires ranking **all platform homes** on two metrics:
1. Energy efficiency (lowest bill).
2. Comfort satisfaction (% of minutes in user's comfort band).

### Scalability Impact:
* **The Global Bottleneck**: In a distributed streaming system, data is partitioned by key so that tasks can execute independently and concurrently across multiple nodes. To compute a global leaderboard ranking, all users' data must be re-keyed to a single common key (`"GLOBAL_LEADERBOARD"`).
* **Partition Funneling**: Consequently, all daily energy bills funnel into **partition 0** of the `leaderboard-ranking-store-repartition` topic. A single StreamTask (`3_0`) is forced to process all records.
* **Impact**:
  * As the number of contracted homes grows from 10 to 1,000,000 homes, Sub-topologies 0, 1, and 2 scale linearly by increasing topic partitions.
  * In contrast, Sub-topology 3 remains bound to a single worker node.
* **Architectural Solutions**:
  1. **Hierarchical / Geo-sharded Leaderboards**: Cluster homes by neighbourhood, city, or postal code (`<postal_code>`). This maintains high parallelism while only computing top-$K$ rankings globally.
  2. **External Batch Analytics / OLAP**: Since the leaderboard is calculated once per simulated day (24 minutes), offloading daily ranking computation to an OLAP query on InfluxDB avoids bottlenecking the real-time Kafka Streams event pipeline.

---

## 5. 3rd Level Function: Backpressure, Scaling & Fault Tolerance Experiment

### 5.1 Experiment Setup: Simulating a Slow Actuation Process
An artificial sleep delay is injected into Pipeline P4 (Actuate) using the environment variable `SIMULATE_SLOW_ACTUATION_MS` in `ActuationProcessor.java`:
```java
// Inside ActuationProcessor.java:
if (sleepMs > 0) {
    Thread.sleep(sleepMs);
}
```

### 5.2 Observations & Root-Cause Analysis

#### 1. Consumer Lag Growth
* **Intake Rate**: Each home has 5 room sensors emitting at 1 msg/sec ($5 \text{ msgs/second}$).
* **Processing Rate with 500ms Sleep**: A single `StreamThread` can only process at most $1 / 0.5\text{s} = 2 \text{ msgs/second}$.
* **Deficit & Backpressure**: The intake rate exceeds processing throughput by $3 \text{ msgs/second}$.
* **Observation**: Inspecting Kafka via `/opt/kafka/bin/kafka-consumer-groups.sh` shows the `LOG-END-OFFSET` advancing rapidly while `CURRENT-OFFSET` falls behind. **Consumer Lag accumulates continuously** on the active partitions.

#### 2. Risk of `max.poll.interval.ms` Breaches
* Kafka Consumer's poll loop periodically fetches records from Kafka brokers.
* If processing a single batch of records exceeds `max.poll.interval.ms` (default: 300,000 ms), the broker's group coordinator marks the consumer instance dead and evicts it from the group.
* **Cascade Effect**: Eviction triggers a consumer rebalance, stalling all stream processing while partitions are revoked and reassigned, only to fail again when processing resumes slowly.

#### 3. Thread Contention & Task Starvation (Head-of-Line Blocking)
* In a single topology, tasks belonging to different sub-topologies are assigned to the same worker `StreamThread`.
* When a thread blocks in P4 (Actuation), it cannot advance its assigned tasks for P5 (Home Stats), P6 (Energy Bill), or P7 (Alerts). Backpressure in one pipeline degrades the latency of the entire application.

### 5.3 Solving Backpressure by Scaling

#### Level 1: Scaling Stream Threads (Vertical Scaling)
* Increasing `NUM_STREAM_THREADS` from `1` to `3` in `infrastructure/docker-compose.yml`:
  ```yaml
  environment:
    - NUM_STREAM_THREADS=3
  ```
* Kafka Streams spawns 3 independent worker threads inside the same JVM instance.
* Each thread receives exclusive ownership of one partition ($P_0, P_1, P_2$).
* Throughput triples, allowing the application to process up to $3 \times 2 = 6 \text{ msgs/second}$, stopping the accumulation of consumer lag.

#### Level 2: Scaling Application Instances (Horizontal Scaling)
* Running multiple container instances with the same `application.id`:
  ```powershell
  docker compose -f infrastructure/docker-compose.yml up --scale kafka_streams_app=2 -d
  ```
* The consumer group coordinator dynamically assigns the 12 active tasks across the two container instances (e.g. 6 tasks to Instance 1, 6 tasks to Instance 2).
* Processing load is distributed evenly across CPU cores and container limits.

### 5.4 Fault Tolerance & State Store Recovery Demonstration
To verify resilience and state recovery:
1. Two instances (`kafka_streams_app_1` and `kafka_streams_app_2`) run concurrently with active actuation state in `heatpump-state-store`.
2. One instance is forcefully killed:
   ```powershell
   docker stop infrastructure-kafka_streams_app-1
   ```
3. **Rebalance & State Restoration Process**:
   * The active broker detects the missing heartbeat and initiates a group rebalance.
   * `kafka_streams_app_2` receives the orphaned tasks previously assigned to Instance 1.
   * **Changelog Replay**: `kafka_streams_app_2` reads the backing changelog topic `iot-cloud-streams-app-heatpump-state-store-changelog` from Kafka and restores the RocksDB local state store to the exact state before the failure.
   * Processing resumes without duplicate command emissions and with zero state loss.

---

## 6. 3rd Level Function: Minikube Kubernetes Cloud Deployment

The cloud infrastructure is fully containerized and described with declarative Kubernetes manifests located in [`infrastructure/k8s/`](file:///c:/Users/gerar/OneDrive/Desktop/Iot%20Application/infrastructure/k8s).

### 6.1 Kubernetes Resources Overview

| Resource Manifest | Kind | Role & Configuration |
| :--- | :--- | :--- |
| `00-namespace.yaml` | `Namespace` | Creates isolated namespace `iot-cloud` |
| `01-mqtt-cloud.yaml` | `ConfigMap`, `Deployment`, `Service` | Eclipse Mosquitto listening on 1883, NodePort 31883 |
| `02-kafka.yaml` | `Deployment`, `Service` | Apache Kafka 3.7.0 in KRaft mode (Port 9092, Controller 9093) |
| `03-init-kafka-job.yaml` | `Job` | Auto-provisions all 8 topics with 3 partitions and compaction |
| `04-influxdb.yaml` | `Deployment`, `Service` | InfluxDB 2.7 with automated token/bucket init, NodePort 30086 |
| `05-ingestor.yaml` | `Deployment` | Subscribes to `mqtt-cloud:1883`, publishes to `kafka:9092` |
| `06-storage.yaml` | `Deployment` | Consumes all Kafka topics, writes to `influxdb:8086` |
| `07-commander.yaml` | `Deployment` | Subscribes to commands/alerts, forwards to `mqtt-cloud:1883` |
| `08-kafka-streams-app.yaml` | `Deployment` | Scaled with `replicas: 2`, runs distributed stream processing |
| `kustomization.yaml` | `Kustomization` | Bundles all resources for single-command deployment |

### 6.2 Deploying to Minikube
Run the automated deployment script:
```powershell
# On Windows (PowerShell)
.\scripts\deploy_minikube.ps1

# Or on Linux / macOS
chmod +x ./scripts/deploy_minikube.sh
./scripts/deploy_minikube.sh
```

Or deploy manually using standard `kubectl`:
```bash
# Point Docker CLI to Minikube daemon
eval $(minikube docker-env)

# Build local images inside Minikube
docker build -t iot-ingestor:latest cloud_services/ingestor
docker build -t iot-storage:latest cloud_services/storage
docker build -t iot-commander:latest cloud_services/commander
docker build -t iot-kafka-streams-app:latest kafka_streams_app

# Apply Kubernetes manifests
kubectl apply -k infrastructure/k8s
```

Verify running pods:
```bash
kubectl get pods -n iot-cloud -w
```

---

## 7. Verification & Testing Guide

### 7.1 Start Local Docker Infrastructure
```powershell
docker compose -f infrastructure/docker-compose.yml up --build -d
docker compose -f user/docker-compose.yml --project-name home1 up --build -d
```

### 7.2 Run Verification Scripts
* **Phase 1 Verification**:
  ```powershell
  python scripts/verify_phase1.py
  ```
* **Phase 2 Verification (All Measurements & Topics)**:
  ```powershell
  python scripts/verify_phase2.py
  ```
* **Phase 3 Backpressure Monitoring**:
  ```powershell
  python scripts/monitor_lag.py
  ```


#!/usr/bin/env bash
set -e

echo "=========================================================="
echo "   Deploying IoT Cloud Platform Services to Minikube       "
echo "=========================================================="

# 1. Point Docker to Minikube environment
echo -e "\n[1/3] Pointing Docker CLI to Minikube daemon..."
eval $(minikube docker-env)

# 2. Build application container images directly in Minikube's Docker
echo -e "\n[2/3] Building container images inside Minikube..."
docker build -t iot-ingestor:latest cloud_services/ingestor
docker build -t iot-storage:latest cloud_services/storage
docker build -t iot-commander:latest cloud_services/commander
docker build -t iot-kafka-streams-app:latest kafka_streams_app

# 3. Apply Kubernetes manifests
echo -e "\n[3/3] Applying Kubernetes manifests in namespace 'iot-cloud'..."
kubectl apply -k infrastructure/k8s

echo "=========================================================="
echo "  Deployment Submitted Successfully!                      "
echo "=========================================================="
echo "Check status with: kubectl get pods -n iot-cloud -w"
echo "Open InfluxDB UI with: minikube service influxdb -n iot-cloud"

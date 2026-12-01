Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "   Deploying IoT Cloud Platform Services to Minikube       " -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

# 1. Point Docker to Minikube environment
Write-Host "`n[1/3] Configuring Docker CLI to use Minikube daemon..." -ForegroundColor Yellow
& minikube docker-env --shell powershell | Invoke-Expression

# 2. Build application container images directly in Minikube's Docker
Write-Host "`n[2/3] Building container images inside Minikube..." -ForegroundColor Yellow

Write-Host "  -> Building Ingestor image (iot-ingestor:latest)..."
docker build -t iot-ingestor:latest cloud_services/ingestor

Write-Host "  -> Building Storage image (iot-storage:latest)..."
docker build -t iot-storage:latest cloud_services/storage

Write-Host "  -> Building Commander image (iot-commander:latest)..."
docker build -t iot-commander:latest cloud_services/commander

Write-Host "  -> Building Kafka Streams App image (iot-kafka-streams-app:latest)..."
docker build -t iot-kafka-streams-app:latest kafka_streams_app

# 3. Apply Kubernetes manifests
Write-Host "`n[3/3] Applying Kubernetes manifests in namespace 'iot-cloud'..." -ForegroundColor Yellow
kubectl apply -k infrastructure/k8s

Write-Host "`n==========================================================" -ForegroundColor Green
Write-Host "  Deployment Submitted Successfully!                      " -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Green
Write-Host "Check status with:"
Write-Host "  kubectl get pods -n iot-cloud -w"
Write-Host "`nAccess Services:"
Write-Host "  Cloud MQTT NodePort: minikube ip:31883"
Write-Host "  InfluxDB UI NodePort: minikube service influxdb -n iot-cloud"

$ErrorActionPreference = "Stop"

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "   Deploying IoT Cloud Platform Services to Minikube       " -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

# 1. Verify Minikube cluster is running
Write-Host "`n[1/3] Checking Minikube cluster status..." -ForegroundColor Yellow
minikube status
if ($LASTEXITCODE -ne 0) {
    throw "Minikube is not running. Start it with 'minikube start' first."
}

# 2. Build JAR and container images, then load into Minikube
Write-Host "`n[2/3] Building artifacts and loading images into Minikube..." -ForegroundColor Yellow

Write-Host "  -> Packaging Kafka Streams App JAR..."
Push-Location "kafka_streams_app"
try {
    mvn clean package -DskipTests
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to build kafka-streams-app JAR."
    }
}
finally {
    Pop-Location
}

$images = @(
    @{ Name = "iot-ingestor:latest"; Context = "cloud_services/ingestor" },
    @{ Name = "iot-storage:latest"; Context = "cloud_services/storage" },
    @{ Name = "iot-commander:latest"; Context = "cloud_services/commander" },
    @{ Name = "iot-kafka-streams-app:latest"; Context = "kafka_streams_app" }
)

foreach ($img in $images) {
    Write-Host "  -> Building $($img.Name)..."
    docker build -t $img.Name $img.Context
    if ($LASTEXITCODE -ne 0) {
        throw "Docker build failed for $($img.Name)."
    }

    Write-Host "  -> Loading $($img.Name) into Minikube..."
    minikube image load $img.Name
    if ($LASTEXITCODE -ne 0) {
        throw "minikube image load failed for $($img.Name)."
    }
}

# 3. Apply Kubernetes manifests
Write-Host "`n[3/3] Applying Kubernetes manifests in namespace 'iot-cloud'..." -ForegroundColor Yellow
kubectl apply -k infrastructure/k8s
if ($LASTEXITCODE -ne 0) {
    throw "kubectl apply failed."
}

Write-Host "`n==========================================================" -ForegroundColor Green
Write-Host "  Deployment Submitted Successfully!                      " -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Green
Write-Host "Check status with:"
Write-Host "  kubectl get pods -n iot-cloud -w"
Write-Host "`nAccess Services:"
Write-Host "  Cloud MQTT NodePort: minikube ip:31883"
Write-Host "  InfluxDB UI NodePort: minikube service influxdb -n iot-cloud"
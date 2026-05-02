# Start script for Real-Time Clickstream Analytics Pipeline

$ErrorActionPreference = "Stop"

function Invoke-Step {
    param(
        [Parameter(Mandatory = $true)]
        [string] $Description,

        [Parameter(Mandatory = $true)]
        [scriptblock] $Command
    )

    Write-Host $Description
    & $Command
    if ($LASTEXITCODE -ne 0) {
        throw "Command failed: $Description"
    }
}

Write-Host "Starting Real-Time Clickstream Analytics Pipeline..."
Write-Host ""

Write-Host "Checking Docker engine..."
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker engine is not running. Open Docker Desktop and wait until it says it is running, then run .\start.ps1 again."
}

$previousComposeBake = $env:COMPOSE_BAKE
$previousBuildxAttestations = $env:BUILDX_NO_DEFAULT_ATTESTATIONS
$env:COMPOSE_BAKE = "false"
$env:BUILDX_NO_DEFAULT_ATTESTATIONS = "1"

Push-Location "$PSScriptRoot\infra"
try {
    Invoke-Step "Building Docker images..." {
        docker compose --progress=plain build
    }

    Write-Host ""
    Invoke-Step "Starting infrastructure services (Kafka, Zookeeper, Postgres, HDFS)..." {
        docker compose up -d zookeeper kafka postgres namenode datanode
    }

    Write-Host ""
    Write-Host "Waiting for services to be healthy..."
    Start-Sleep -Seconds 15

    Write-Host ""
    Invoke-Step "Initializing database tables..." {
        docker compose up init-db
    }

    Write-Host ""
    Invoke-Step "Setting up HDFS directories..." {
        docker compose up init-hdfs
    }

    Write-Host ""
    Invoke-Step "Starting application services (Generator, Spark, Dashboard)..." {
        docker compose up -d generator spark-streaming dashboard
    }

    Write-Host ""
    Write-Host "Pipeline started successfully!"
    Write-Host ""
    Write-Host "Dashboard available at: http://localhost:8501"
    Write-Host "View logs with: docker compose logs -f"
    Write-Host "Stop with: docker compose down"
    Write-Host ""
    Write-Host "Services:"
    Write-Host "  - Kafka: localhost:9092"
    Write-Host "  - Postgres: localhost:5432"
    Write-Host "  - HDFS Namenode UI: http://localhost:9870"
    Write-Host "  - Streamlit Dashboard: http://localhost:8501"
}
finally {
    Pop-Location
    $env:COMPOSE_BAKE = $previousComposeBake
    $env:BUILDX_NO_DEFAULT_ATTESTATIONS = $previousBuildxAttestations
}

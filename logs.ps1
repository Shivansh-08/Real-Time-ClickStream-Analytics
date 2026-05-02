# Follow useful logs for a live project demo.

$ErrorActionPreference = "Stop"

Write-Host "Checking Docker engine..."
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker engine is not running. Open Docker Desktop and wait until it says it is running, then run .\logs.ps1 again."
}

Push-Location "$PSScriptRoot\infra"
try {
    Write-Host "Following live logs for generator, Spark, and dashboard..."
    Write-Host "Press Ctrl+C to stop watching logs."
    Write-Host ""

    docker compose logs -f --tail=80 generator spark-streaming dashboard
}
finally {
    Pop-Location
}

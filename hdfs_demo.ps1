# Show HDFS logs and archived raw event files for a live project demo.

$ErrorActionPreference = "Stop"

Write-Host "Checking Docker engine..."
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker engine is not running. Open Docker Desktop and wait until it says it is running, then run .\hdfs_demo.ps1 again."
}

Push-Location "$PSScriptRoot\infra"
try {
    Write-Host "HDFS container status..."
    docker compose ps namenode datanode

    Write-Host ""
    Write-Host "HDFS cluster report..."
    docker exec clickstream-hdfs-namenode hdfs dfsadmin -fs hdfs://namenode:8020 -report

    Write-Host ""
    Write-Host "Archived raw event files in HDFS..."
    docker exec clickstream-hdfs-namenode hdfs dfs -fs hdfs://namenode:8020 -ls -h /clickstream/raw_events

    Write-Host ""
    Write-Host "Archived raw event storage usage..."
    docker exec clickstream-hdfs-namenode hdfs dfs -fs hdfs://namenode:8020 -du -h /clickstream/raw_events

    Write-Host ""
    Write-Host "Recent HDFS namenode logs..."
    docker logs --tail 20 clickstream-hdfs-namenode

    Write-Host ""
    Write-Host "Recent HDFS datanode logs..."
    docker logs --tail 20 clickstream-hdfs-datanode

    Write-Host ""
    Write-Host "Tip: to follow live HDFS logs, run:"
    Write-Host "docker compose logs -f namenode datanode"
}
finally {
    Pop-Location
}

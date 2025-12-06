#!/usr/bin/env bash
# infra/hdfs_setup.sh
# Setup script for HDFS directories used by the clickstream pipeline
# This script should be run after HDFS namenode/datanode containers are up

set -e

HDFS_NAMENODE="${HDFS_NAMENODE:-hdfs://namenode:9000}"
HDFS_ARCHIVE_PATH="${HDFS_ARCHIVE_PATH:-/clickstream/raw_events}"

echo "Setting up HDFS directories for clickstream pipeline..."
echo "Namenode: $HDFS_NAMENODE"
echo "Archive path: $HDFS_ARCHIVE_PATH"

# Wait for HDFS to be ready
echo "Waiting for HDFS to be ready..."
until docker exec clickstream-hdfs-namenode hdfs dfsadmin -report 2>/dev/null; do
    echo "Waiting for HDFS namenode..."
    sleep 2
done

# Create directories
echo "Creating HDFS directories..."
docker exec clickstream-hdfs-namenode hdfs dfs -mkdir -p "$HDFS_ARCHIVE_PATH" || true
docker exec clickstream-hdfs-namenode hdfs dfs -chmod 777 "$HDFS_ARCHIVE_PATH" || true

echo "✅ HDFS setup complete!"
echo "You can verify with: docker exec clickstream-hdfs-namenode hdfs dfs -ls $HDFS_ARCHIVE_PATH"

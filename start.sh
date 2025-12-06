#!/bin/bash
# Start script for Real-Time Clickstream Analytics Pipeline

set -e

echo "🚀 Starting Real-Time Clickstream Analytics Pipeline..."
echo ""

cd "$(dirname "$0")/infra"

echo "📦 Building Docker images..."
docker-compose build

echo ""
echo "🔧 Starting infrastructure services (Kafka, Zookeeper, Postgres, HDFS)..."
docker-compose up -d zookeeper kafka postgres namenode datanode

echo ""
echo "⏳ Waiting for services to be healthy..."
sleep 15

echo ""
echo "🗄️  Initializing database tables..."
docker-compose up init-db

echo ""
echo "📁 Setting up HDFS directories..."
docker-compose up init-hdfs

echo ""
echo "🔄 Starting application services (Generator, Spark, Dashboard)..."
docker-compose up -d generator spark-streaming dashboard

echo ""
echo "✅ Pipeline started successfully!"
echo ""
echo "📊 Dashboard available at: http://localhost:8501"
echo "📝 View logs with: docker-compose logs -f"
echo "🛑 Stop with: docker-compose down"
echo ""
echo "Services:"
echo "  - Kafka: localhost:9092"
echo "  - Postgres: localhost:5432"
echo "  - HDFS Namenode UI: http://localhost:9870"
echo "  - Streamlit Dashboard: http://localhost:8501"



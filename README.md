# Real-Time Clickstream Analytics Pipeline

## Overview

A real-time e-commerce clickstream analytics pipeline that:
- Simulates user click events and publishes them to Kafka
- Processes events with PySpark Structured Streaming (windowed aggregations, sessionization)
- Archives raw events to HDFS
- Stores KPIs/alerts in PostgreSQL
- Exposes a live Streamlit dashboard for business users

## Architecture

**6-Tier Architecture:**

1. **Ingress / Simulation (Generator)**
   - Python script produces JSON click events to Kafka topic `clicks`

2. **Message Bus**
   - Kafka (Docker) provides durable streaming ingestion

3. **Processing (Stream Layer)**
   - PySpark Structured Streaming consumes Kafka, does windowed aggregations, sessionization, anomaly detection (simple rules)
   - Writes KPIs to PostgreSQL and raw JSON archives into HDFS

4. **Storage**
   - HDFS for raw event archive
   - PostgreSQL for KPI/alert serving

5. **Presentation**
   - Streamlit dashboard with interactive Plotly charts displays real-time metrics, trends, and KPIs
   - Features include: active users trends, top products visualization, conversion rate analytics, and event type distributions

6. **Infra (DevOps)**
   - Docker Compose for Kafka, Zookeeper, HDFS, Postgres

## Prerequisites

**For Docker setup (recommended):**
- Docker & Docker Compose

**For local development:**
- Python 3.8+
- Java 11 (required for PySpark 3.3.2 - Java 17+ is incompatible)
- pip (to install Python dependencies)

## Quick Start

### Option 1: Docker (Recommended - One Command Start)

Simply run:

```bash
./start.sh
```

This script will:
1. Build all Docker images
2. Start infrastructure services (Kafka, Zookeeper, Postgres, HDFS)
3. Initialize database tables
4. Setup HDFS directories
5. Start all application services (Generator, Spark, Dashboard)

**Access the dashboard:** http://localhost:8501

The dashboard features:
- Real-time KPI metrics (Active Users, Conversion Rate, Top Products, Total Events)
- Interactive charts: Active Users trend, Top Products bar chart, Conversion Rate timeline, Event Types distribution
- Tabbed data views for recent analytics data

**View logs:**
```bash
cd infra
docker-compose logs -f
```

**Stop everything:**
```bash
cd infra
docker-compose down
```

### Option 2: Manual Setup (Local Development)

If you prefer to run components locally:

#### 1. Start Infrastructure Services

```bash
cd infra
docker-compose up -d zookeeper kafka postgres namenode datanode
```

Wait for all services to be healthy (check with `docker-compose ps`).

#### 2. Setup HDFS Directories

```bash
cd infra
bash hdfs_setup.sh
```

#### 3. Create PostgreSQL Tables

```bash
python3 create_tables.py
```

#### 4. Install Python Dependencies

```bash
# Generator dependencies
pip install -r generator/requirements.txt

# Spark dependencies
pip install -r spark/requirements.txt

# Dashboard dependencies
pip install -r dashboard/requirements.txt
```

#### 5. Start PySpark Streaming Application

```bash
cd spark
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 streaming_app.py
```

Or run directly with Python (if PySpark is installed):
```bash
cd spark
python3 streaming_app.py
```

**Note:** Ensure you have the Kafka connector package. If using `spark-submit`, the `--packages` flag will download it automatically.

#### 6. Start Event Generator

In a new terminal:
```bash
cd generator
python3 click_generator.py --bootstrap-servers localhost:9092 --topic clicks --rate 10
```

#### 7. Start Streamlit Dashboard

In another terminal:
```bash
cd dashboard
streamlit run app.py
```

The dashboard will be available at `http://localhost:8501`

## Configuration

### Environment Variables

**Generator:**
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `clicks`)

**Spark Streaming:**
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `clicks`)
- `POSTGRES_HOST` (default: `localhost`)
- `POSTGRES_PORT` (default: `5432`)
- `POSTGRES_DB` (default: `clickstream`)
- `POSTGRES_USER` (default: `postgres`)
- `POSTGRES_PASSWORD` (default: `postgres`)
- `HDFS_NAMENODE` (default: `hdfs://namenode:9000`)
- `HDFS_ARCHIVE_PATH` (default: `/clickstream/raw_events`)

**Dashboard:**
- `POSTGRES_HOST` (default: `localhost`)
- `POSTGRES_PORT` (default: `5432`)
- `POSTGRES_DB` (default: `clickstream`)
- `POSTGRES_USER` (default: `postgres`)
- `POSTGRES_PASSWORD` (default: `postgres`)

## Project Structure

```
Real-Time-Clickstream-analytics-pipeline/
├── generator/
│   ├── click_generator.py      # Kafka event producer
│   ├── generator_server.py     # Legacy TCP server (not used)
│   ├── send_clicks.py          # Legacy TCP client (not used)
│   └── requirements.txt
├── spark/
│   ├── streaming_app.py        # PySpark Structured Streaming app
│   ├── Dockerfile               # Spark container image
│   └── requirements.txt
├── dashboard/
│   ├── app.py                  # Streamlit dashboard with interactive charts
│   ├── Dockerfile               # Dashboard container image
│   └── requirements.txt         # Includes plotly for visualizations
├── infra/
│   ├── docker-compose.yml      # Kafka, ZK, Postgres, HDFS
│   ├── hdfs_setup.sh           # HDFS directory setup
│   └── init-db/                # Database initialization scripts
├── sql/
│   └── create_tables.sql       # PostgreSQL table schemas
├── docs/
│   └── architecture.md
├── create_tables.py            # Script to create DB tables
├── check_pg.py                 # Utility to check PostgreSQL
├── start.sh                    # One-command startup script
├── .gitignore                  # Git ignore patterns
└── README.md
```

## KPI Tables

The pipeline creates three KPI tables in PostgreSQL:

1. **active_users**: 1-minute windowed active user counts
2. **top_products**: 5-minute windowed product view counts
3. **conversion_rates**: 10-minute windowed conversion funnel metrics

## Troubleshooting

### Streamlit not working
- Ensure Streamlit is installed: `pip install -r dashboard/requirements.txt`
- Check PostgreSQL connection: `python3 check_pg.py`
- Verify environment variables are set correctly

### Kafka connection issues
- Ensure Kafka is running: `docker-compose ps` in `infra/` directory
- Check Kafka logs: `docker logs clickstream-kafka`
- Verify bootstrap servers address matches your setup

### HDFS connection issues
- Ensure HDFS containers are running: `docker-compose ps`
- Check HDFS status: `docker exec clickstream-hdfs-namenode hdfs dfsadmin -report`
- For local testing, you can disable HDFS archiving by commenting out the archive query in `streaming_app.py`

### Spark Kafka connector
- Ensure you're using the correct Kafka connector package version matching your Spark version
- For Spark 3.3.2: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2`
- The Docker setup automatically includes all required Kafka connector JARs

### Java version compatibility
- Spark 3.3.2 requires Java 11 (not Java 17+)
- Java 17+ is incompatible due to DirectByteBuffer constructor changes
- The Docker setup automatically installs Java 11 from Adoptium

## Dashboard Features

The Streamlit dashboard provides:

- **Real-Time KPI Cards**: Active users, conversion rate, top product, and total events
- **Interactive Charts** (powered by Plotly):
  - Active Users Over Time: Line chart showing user activity trends
  - Top Products by Views: Horizontal bar chart of most viewed products
  - Conversion Rate Trend: Timeline visualization of conversion metrics
  - Event Types Distribution: Pie chart breakdown of event types
- **Data Tables**: Tabbed interface for viewing recent analytics data
- **Auto-refresh**: Dashboard updates every 5 seconds (configurable via `CACHE_TTL`)

## Development Notes

- The generator produces realistic e-commerce events (page views, add to cart, purchases, searches)
- Spark processes events in real-time with 1-minute, 5-minute, and 10-minute windows
- Raw events are archived to HDFS every 30 seconds
- The dashboard refreshes every 5 seconds (configurable via `CACHE_TTL`)
- Dashboard uses Plotly for interactive, responsive visualizations
- Spark 3.3.2 requires Java 11 (Java 17+ is incompatible due to DirectByteBuffer changes)

## License

MIT

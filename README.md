# 🌦️ Weather ETL Data Pipeline

A production-grade ETL pipeline that ingests real-time weather data from OpenWeatherMap API, validates and transforms it, then loads it into a PostgreSQL data warehouse. Orchestrated with Apache Airflow.

## Architecture

```
OpenWeatherMap API
        ↓
   [Extract] → Fetch weather for 6 cities
        ↓
   [Validate] → Data quality checks
        ↓
   [Transform] → Enrich with comfort index, heat index
        ↓
   [Load] → PostgreSQL (raw + daily summaries)
        ↓
   [Monitor] → Airflow UI + data quality scripts
```

## Tech Stack

| Tool | Purpose |
|------|---------|
| **Apache Airflow 2.8** | Pipeline orchestration & scheduling |
| **PostgreSQL 15** | Data warehouse storage |
| **Redis** | Celery task broker |
| **Docker Compose** | Local deployment |
| **Python 3.11** | ETL logic |

## Features

- ⏰ **Hourly scheduling** via Airflow DAG
- ✅ **Data quality checks** (nulls, ranges, freshness)
- 🔄 **Idempotent loads** with ON CONFLICT DO NOTHING
- 📊 **Daily aggregations** for analytics
- 🧪 **Unit tested** DAG logic
- 🐳 **Fully Dockerized** setup

## Quick Start

```bash
# 1. Clone and setup
git clone https://github.com/YOUR_USERNAME/data-pipeline-etl.git
cd data-pipeline-etl

# 2. Set your OpenWeatherMap API key
# (free tier works — sign up at openweathermap.org)
echo "OPENWEATHER_API_KEY=your_key_here" > .env

# 3. Start all services
docker compose up -d

# 4. Access Airflow UI
# URL: http://localhost:8080
# Username: airflow | Password: airflow

# 5. Enable and trigger the DAG
# In the UI, toggle ON "weather_etl_pipeline" and click "Trigger DAG"
```

## Project Structure

```
data-pipeline-etl/
├── dags/
│   └── weather_etl_dag.py      # Main Airflow DAG
├── scripts/
│   ├── init_db.sql             # Database schema
│   └── data_quality.py         # Standalone DQ checks
├── tests/
│   └── test_dag.py             # Unit tests
├── data/                       # Sample data files
├── docker-compose.yml
└── requirements.txt
```

## DAG Overview

```
start → extract → validate → transform → load → summarize → end
```

Each task is independently retried up to 3 times with 5-minute delays.

## Data Model

### `raw_weather`
Raw ingested records, one row per city per API call.

### `weather_daily_summary`
Aggregated daily stats (min/max/avg temp, dominant condition).

### `pipeline_runs`
Audit log of every DAG run.

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Data Quality Checks

```bash
python scripts/data_quality.py
```

Checks: null temperatures, future timestamps, humidity range, data freshness.

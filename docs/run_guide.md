# GameSight Analytics - Run Guide (End-to-End)

This guide explains exactly how to start and validate the full project locally on Windows.

## 1) Prerequisites

Install these first:
- Python 3.11+
- Docker Desktop (with Docker Compose enabled)
- Git (optional but recommended)

Also create API keys for:
- Twitch
- Reddit
- YouTube
- Steam

## 2) Open the project

PowerShell:
cd C:\Users\Makrembz\OneDrive\Desktop\Workspace\Projet data\GameSight-Analytics

## 3) Configure environment variables

1. Copy `.env.example` to `.env`
2. Fill real API keys in `.env`
3. Follow the dedicated setup guide: `docs/api_keys_setup.md`

Minimum required fields:
- TWITCH_CLIENT_ID
- TWITCH_CLIENT_SECRET
- REDDIT_CLIENT_ID
- REDDIT_CLIENT_SECRET
- REDDIT_USER_AGENT
- YOUTUBE_API_KEY
- STEAM_API_KEY
- KAFKA_BOOTSTRAP_SERVERS=localhost:9092

## 4) Create and activate Python environment

PowerShell:
python -m venv .venv
.venv\Scripts\Activate
pip install --upgrade pip
pip install -r requirements.txt

## 5) Start infrastructure with Docker

PowerShell:
docker compose up -d

This starts:
- Zookeeper
- Kafka
- Kafka UI
- PostgreSQL
- Spark Master + Worker
- Airflow Webserver + Scheduler
- Prometheus
- Grafana
- Streamlit container

Check status:
docker compose ps

## 6) Create Kafka topics

PowerShell:
python -m ingestion.kafka_setup

Expected result:
- Topics are created (or already exist)
- No connection errors to Kafka

## 7) Start data ingestion producers

Open separate terminals and run:

Terminal 1:
python -m ingestion.producers.twitch_producer

Terminal 2:
python -m ingestion.producers.reddit_producer

Terminal 3:
python -m ingestion.producers.youtube_producer

Terminal 4:
python -m ingestion.producers.steam_producer

Optional Terminal 5:
python -m ingestion.producers.kick_producer

Validation:
- Kafka UI at http://localhost:8080
- Verify message flow in topics starting with gamesight.

## 8) Start real-time stream processing

New terminal:
python -m processing.streaming.stream_processor

Optional real-time trending detector:
python -m processing.streaming.trending_detector

Validation:
- Check data folders created in data/delta_lake/bronze
- No Spark streaming errors in terminal

## 9) Run batch ETL (Bronze -> Silver -> Gold)

New terminal:
python -m processing.batch.silver_etl
python -m processing.batch.gold_etl

Then run analytics jobs:
python -m analytics.trending
python -m analytics.sentiment
python -m analytics.influencer
python -m analytics.prediction

Validation:
- data/delta_lake/silver contains cleaned tables
- data/delta_lake/gold contains analytics tables

## 10) Launch dashboard and API

Dashboard:
streamlit run serving/dashboard/app.py

API:
uvicorn serving.api.main:app --reload --port 8000

Open:
- Streamlit: http://localhost:8501
- FastAPI docs: http://localhost:8000/docs

## 11) Airflow orchestration (optional but recommended)

Airflow UI:
http://localhost:8082

Default login from compose setup:
- user: admin
- password: admin

DAGs to enable:
- gamesight_ingestion
- gamesight_batch_processing
- gamesight_ml_training

## 12) Monitoring and health checks

Open:
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

Run quick health check:
python -m monitoring.health_check

Expected output:
- kafka: true
- delta_bronze/silver/gold: true
- overall: true

## 13) Run tests

PowerShell:
pytest -q

If pytest is missing:
pip install pytest

## 14) Demo checklist (for your final presentation)

Use this order for a clean live demo:
1. Show architecture document
2. Show Kafka topics receiving live events
3. Show Spark streaming running
4. Show Delta Lake Bronze/Silver/Gold data
5. Show dashboard pages:
   - Overview
   - Trending Games
   - Sentiment Analysis
   - Influencer Tracker
   - Popularity Prediction
6. Show API endpoint examples in Swagger
7. Show Airflow DAG runs
8. Show monitoring dashboards

## 15) Common issues and fixes

1) Kafka connection error
- Verify docker compose ps
- Ensure KAFKA_BOOTSTRAP_SERVERS=localhost:9092
- Restart Kafka service:
  docker compose restart kafka zookeeper

2) Spark package/jar errors
- Ensure internet access for Spark package downloads
- Re-run with clean terminal after docker services are healthy

3) API quota limits (YouTube/Reddit/Twitch)
- Reduce polling frequency in config/settings.py
- Start with fewer queries/subreddits

4) Empty Gold tables
- Ensure producers are running first
- Then run stream processor
- Then run silver_etl and gold_etl again

5) Airflow DAG import errors
- Verify PYTHONPATH includes project root
- Recreate Airflow containers:
  docker compose down
  docker compose up -d

## 16) Recommended first successful run (minimal)

If you want fastest validation path:
1. Fill .env keys for Twitch, Reddit, YouTube only
2. Start docker services
3. Start Twitch + Reddit + YouTube producers
4. Start stream_processor
5. Run silver_etl + gold_etl + analytics.trending
6. Open Streamlit dashboard

This gives a working MVP quickly; add Steam/Kick after.

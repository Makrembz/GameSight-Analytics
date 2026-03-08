# 🎮 GameSight Analytics

**Conception et mise en place de l'architecture Data d'un Système d'Information d'Entreprise**

> Real-time gaming intelligence platform that collects data from streaming platforms (Twitch, Kick), social media (Reddit, YouTube), and gaming platforms (Steam) to detect trending genres, gameplay mechanics, player preferences, and sentiment.

---

## 📋 Table of Contents

- [Architecture Overview](#architecture-overview)
- [Project Structure](#project-structure)
- [Key Features](#key-features)
- [Data Sources](#data-sources)
- [Technology Stack](#technology-stack)
- [Getting Started](#getting-started)
- [Running the System](#running-the-system)
- [Dashboards](#dashboards)
- [Architecture Details](#architecture-details)

---

## 🏗️ Architecture Overview

```
                 DATA SOURCES
 ┌─────────────────────────────────────────────┐
 │ Twitch │ Kick │ Reddit │ YouTube │ Steam    │
 └──────────────────┬──────────────────────────┘
                    │
                    ▼
            DATA INGESTION LAYER
         ┌──────────────────────┐
         │    Apache Kafka       │
         │  (9 dedicated topics) │
         └──────────┬───────────┘
                    │
          ┌─────────┴──────────┐
          ▼                    ▼
  STREAM PROCESSING      BATCH PROCESSING
  ┌──────────────┐      ┌──────────────┐
  │ Spark Struct. │      │  PySpark     │
  │  Streaming    │      │  Batch Jobs  │
  └──────┬───────┘      └──────┬───────┘
         │                      │
         ▼                      ▼
              DATA LAKE STORAGE
         ┌──────────────────────────┐
         │       Delta Lake          │
         │  ┌────────┬────────┬───┐ │
         │  │ Bronze │ Silver │Gold│ │
         │  │ (raw)  │(clean) │(ag)│ │
         │  └────────┴────────┴───┘ │
         └──────────┬───────────────┘
                    │
                    ▼
          ANALYTICS & ML LAYER
  ┌──────────┬───────────┬──────────┬────────────┐
  │Trending  │ Sentiment │Influencer│ Popularity │
  │Score     │ Analysis  │ Impact   │ Prediction │
  │Builder   │(VADER/TB) │ Tracker  │ (RF/XGB)   │
  └──────────┴───────────┴──────────┴────────────┘
                    │
                    ▼
             SERVING LAYER
  ┌──────────────┬──────────────┬────────────────┐
  │  Streamlit   │  FastAPI     │   Power BI     │
  │  Dashboard   │  REST API   │   Reports      │
  └──────────────┴──────────────┴────────────────┘

             CROSS-CUTTING
  ┌──────────────┬──────────────┬────────────────┐
  │ Airflow      │ Prometheus   │  Data          │
  │ Orchestration│ + Grafana    │  Governance    │
  └──────────────┴──────────────┴────────────────┘
```

---

## 📁 Project Structure

```
GameSight-Analytics/
├── config/                          # Configuration & settings
│   ├── __init__.py
│   └── settings.py                  # Central config (API keys, Kafka, Spark, etc.)
│
├── ingestion/                       # Data Ingestion Layer
│   ├── __init__.py
│   ├── kafka_setup.py               # Kafka admin (topics, producer factory)
│   └── producers/
│       ├── twitch_producer.py       # Twitch API → Kafka
│       ├── reddit_producer.py       # Reddit API → Kafka
│       ├── youtube_producer.py      # YouTube API → Kafka
│       ├── steam_producer.py        # Steam API → Kafka
│       └── kick_producer.py         # Kick API → Kafka
│
├── processing/                      # Data Processing Layer
│   ├── __init__.py
│   ├── spark_session.py             # Spark + Delta Lake session factory
│   ├── streaming/
│   │   ├── stream_processor.py      # Kafka → Bronze (real-time)
│   │   └── trending_detector.py     # Real-time trending computation
│   └── batch/
│       ├── silver_etl.py            # Bronze → Silver transformations
│       └── gold_etl.py              # Silver → Gold aggregations
│
├── storage/                         # Data Lake / Storage Layer
│   ├── __init__.py
│   ├── delta_lake.py                # Delta Lake CRUD operations
│   └── schemas/
│       ├── bronze_schemas.py        # Raw data schemas
│       ├── silver_schemas.py        # Cleaned data schemas
│       └── gold_schemas.py          # Analytics schemas
│
├── analytics/                       # Analytics & ML Layer
│   ├── __init__.py
│   ├── sentiment.py                 # VADER + TextBlob NLP
│   ├── trending.py                  # Composite trending score
│   ├── influencer.py                # Streamer impact analysis
│   └── prediction.py               # RF + XGBoost game popularity
│
├── serving/                         # Serving / Presentation Layer
│   ├── __init__.py
│   ├── dashboard/
│   │   ├── app.py                   # Streamlit main app
│   │   └── pages/
│   │       ├── overview.py          # KPI overview page
│   │       ├── trending.py          # Trending games page
│   │       ├── sentiment.py         # Sentiment analysis page
│   │       ├── influencer.py        # Influencer tracker page
│   │       └── prediction.py        # ML predictions page
│   └── api/
│       └── main.py                  # FastAPI REST API
│
├── orchestration/                   # Workflow Orchestration
│   └── dags/
│       ├── ingestion_dag.py         # Airflow: data collection (every 10 min)
│       ├── batch_processing_dag.py  # Airflow: ETL pipeline (hourly)
│       └── ml_training_dag.py       # Airflow: ML training (daily)
│
├── monitoring/                      # Monitoring & Observability
│   ├── __init__.py
│   ├── health_check.py              # System health + Prometheus metrics
│   └── prometheus.yml               # Prometheus scrape config
│
├── governance/                      # Data Governance
│   ├── __init__.py
│   ├── data_catalog.py              # Metadata catalog for all tables
│   └── data_quality.py              # Quality validation rules
│
├── tests/                           # Automated Tests
│   ├── test_ingestion.py
│   └── test_analytics.py
│
├── docs/                            # Architecture Documentation
│   └── architecture.md              # Detailed architecture document
│
├── docker-compose.yml               # Full infrastructure stack
├── Dockerfile                       # App container image
├── requirements.txt                 # Python dependencies
├── .env.example                     # Environment variables template
├── .gitignore
└── README.md                        # This file
```

---

## 🔑 Key Features

| Module | Description |
|--------|------------|
| **Real-Time Trend Detection** | Tracks trending games across platforms using a composite score |
| **Sentiment Analysis** | NLP-powered community insight from Reddit, YouTube, Steam |
| **Influencer Tracker** | Measures streamer impact on game popularity |
| **Popularity Prediction** | ML models (Random Forest, XGBoost) forecast trending games |
| **Medallion Architecture** | Bronze → Silver → Gold layered Delta Lake |
| **Orchestration** | Airflow DAGs for ingestion, ETL, and ML training |
| **Monitoring** | Prometheus + Grafana observability stack |
| **Data Governance** | Metadata catalog + quality validation rules |

---

## 📡 Data Sources

| Platform | Data Collected | API |
|----------|---------------|-----|
| **Twitch** | Live viewers, streamers, game categories | Twitch Helix API |
| **Kick** | Stream viewers, categories | Unofficial API |
| **Reddit** | Posts, comments, upvotes | PRAW (Reddit API) |
| **YouTube** | Video views, comments, likes | YouTube Data API v3 |
| **Steam** | Player counts, reviews, app details | Steam Web API |

---

## 🛠️ Technology Stack

| Layer | Technology |
|-------|-----------|
| **Ingestion** | Apache Kafka, kafka-python |
| **Processing** | Apache Spark (PySpark), Structured Streaming |
| **Storage** | Delta Lake (Medallion Architecture) |
| **Analytics** | VADER, TextBlob, scikit-learn, XGBoost |
| **Serving** | Streamlit, FastAPI, Power BI |
| **Orchestration** | Apache Airflow |
| **Monitoring** | Prometheus, Grafana |
| **Infrastructure** | Docker, Docker Compose |
| **Database** | PostgreSQL (metadata) |

---

## 🚀 Getting Started

### Prerequisites
- Python 3.11+
- Docker & Docker Compose
- API keys for: Twitch, Reddit, YouTube, Steam

### 1. Clone & configure
```bash
cd GameSight-Analytics
cp .env.example .env
# Edit .env with your API keys
```

### 2. Install dependencies (local dev)
```bash
python -m venv .venv
.venv\Scripts\activate  # Windows
pip install -r requirements.txt
```

### 3. Start infrastructure
```bash
docker compose up -d
```

This starts: Kafka, Zookeeper, Spark, Airflow, PostgreSQL, Prometheus, Grafana.

### 4. Create Kafka topics
```bash
python -m ingestion.kafka_setup
```

---

## ▶️ Running the System

### Start data ingestion (producers)
```bash
python -m ingestion.producers.twitch_producer
python -m ingestion.producers.reddit_producer
python -m ingestion.producers.youtube_producer
python -m ingestion.producers.steam_producer
```

### Start stream processing
```bash
python -m processing.streaming.stream_processor
```

### Run batch ETL
```bash
python -m processing.batch.silver_etl
python -m processing.batch.gold_etl
```

### Run analytics
```bash
python -m analytics.trending
python -m analytics.sentiment
python -m analytics.influencer
python -m analytics.prediction
```

### Launch dashboard
```bash
streamlit run serving/dashboard/app.py
```

### Launch API
```bash
uvicorn serving.api.main:app --reload --port 8000
```

---

## 📊 Dashboards

| Dashboard | URL | Description |
|-----------|-----|-------------|
| **Streamlit** | http://localhost:8501 | Interactive ML dashboard |
| **Kafka UI** | http://localhost:8080 | Kafka topic monitoring |
| **Spark UI** | http://localhost:8081 | Spark job monitoring |
| **Airflow** | http://localhost:8082 | DAG orchestration |
| **Grafana** | http://localhost:3000 | System metrics |
| **Prometheus** | http://localhost:9090 | Raw metrics |
| **API Docs** | http://localhost:8000/docs | FastAPI Swagger UI |

---

## 📐 Trending Score Formula

$$
\text{TrendingScore} = 0.35 \times \text{viewer\_growth} + 0.25 \times \text{reddit\_mentions} + 0.20 \times \text{youtube\_engagement} + 0.20 \times \text{steam\_player\_growth}
$$

---

## 👥 Methodology: Agile Scrum

- **Sprint 0**: Architecture design, tech choices, backlog creation
- **Sprint 1-N**: Incremental development (1-week sprints)
- **Daily standups**, Sprint reviews, Retrospectives
- **Product Backlog** → Sprint Backlog → User Stories → Demo

---

## 📜 License

This project is developed as an academic project for the *Conception et mise en place de l'architecture Data d'un SI* course.

# GameSight Analytics – Dossier d'Architecture Complet

## 1. Vision du Projet

**GameSight Analytics** est une plateforme d'intelligence gaming en temps réel qui collecte des données depuis les plateformes de streaming (Twitch, Kick), les réseaux sociaux (Reddit, YouTube) et les plateformes gaming (Steam) pour détecter les tendances, analyser les sentiments et prédire la popularité des jeux vidéo.

### 1.1 Objectifs métier
- Aider les studios à décider quels jeux développer, financer ou promouvoir
- Identifier les jeux en tendance en temps réel
- Mesurer l'impact des streamers sur la popularité des jeux
- Analyser le sentiment de la communauté gaming
- Prédire les prochains jeux populaires

### 1.2 Secteur : Industrie du jeu vidéo (Gaming Analytics)

---

## 2. Architecture Globale du SI Data

### 2.1 Architecture Logique

L'architecture suit les principes d'une **Lakehouse Architecture** moderne, combinant les avantages d'un Data Lake et d'un Data Warehouse :

```
┌─────────────────────────────────────────────────────────┐
│                    SOURCES DE DONNÉES                    │
│  ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐         │
│  │Twitch│ │ Kick │ │Reddit│ │  YT  │ │Steam │         │
│  └──┬───┘ └──┬───┘ └──┬───┘ └──┬───┘ └──┬───┘         │
└─────┼────────┼────────┼────────┼────────┼───────────────┘
      │        │        │        │        │
      ▼        ▼        ▼        ▼        ▼
┌─────────────────────────────────────────────────────────┐
│                 COUCHE D'INGESTION                       │
│              Apache Kafka (9 topics)                     │
│  ┌───────────────┐  ┌──────────────┐  ┌──────────────┐ │
│  │twitch.streams │  │reddit.posts  │  │steam.players │ │
│  │twitch.games   │  │reddit.comm.  │  │steam.reviews │ │
│  │kick.streams   │  │youtube.vid.  │  │              │ │
│  │               │  │youtube.comm. │  │              │ │
│  └───────────────┘  └──────────────┘  └──────────────┘ │
└─────────────────────────┬───────────────────────────────┘
                          │
              ┌───────────┴───────────┐
              ▼                       ▼
┌─────────────────────┐  ┌─────────────────────┐
│  TRAITEMENT TEMPS   │  │  TRAITEMENT BATCH   │
│       RÉEL          │  │                     │
│ Spark Structured    │  │  PySpark Jobs       │
│   Streaming         │  │  (Silver ETL,       │
│ • Trending Detect.  │  │   Gold ETL,         │
│ • Bronze Landing    │  │   Analytics)        │
└────────┬────────────┘  └────────┬────────────┘
         │                        │
         ▼                        ▼
┌─────────────────────────────────────────────────────────┐
│                    DELTA LAKE                            │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐          │
│  │  BRONZE  │ →  │  SILVER  │ →  │   GOLD   │          │
│  │  (Raw)   │    │ (Clean)  │    │ (Agrégé) │          │
│  │          │    │          │    │          │          │
│  │ 9 tables │    │ 7 tables │    │ 5 tables │          │
│  └──────────┘    └──────────┘    └──────────┘          │
└─────────────────────────┬───────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│               ANALYTICS & MACHINE LEARNING               │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌────────┐ │
│  │Trending  │  │Sentiment │  │Influencer│  │Predict.│ │
│  │Score     │  │ NLP      │  │ Impact   │  │ML Model│ │
│  │          │  │(VADER/TB)│  │          │  │(RF/XGB)│ │
│  └──────────┘  └──────────┘  └──────────┘  └────────┘ │
└─────────────────────────┬───────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                 COUCHE DE SERVICE                        │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐          │
│  │Streamlit │    │ FastAPI  │    │ Power BI │          │
│  │Dashboard │    │ REST API │    │ Reports  │          │
│  │ :8501    │    │  :8000   │    │          │          │
│  └──────────┘    └──────────┘    └──────────┘          │
└─────────────────────────────────────────────────────────┘
```

### 2.2 Architecture Technique

| Composant | Technologie | Justification |
|-----------|------------|---------------|
| Message Broker | Apache Kafka | Haute disponibilité, scalable, support natif Spark Streaming |
| Stream Processing | Spark Structured Streaming | Latence faible, intégration native Kafka + Delta |
| Batch Processing | PySpark | Même API que le streaming, traitement distribué |
| Data Lake | Delta Lake (Medallion) | ACID transactions, time travel, schema enforcement |
| NLP | VADER + TextBlob | Léger, adapté au texte des réseaux sociaux |
| ML | scikit-learn + XGBoost | Robuste, performant, facile à mettre en production |
| Dashboard | Streamlit | Prototypage rapide, intégration Python native |
| API | FastAPI | Haute performance, documentation auto (Swagger) |
| Orchestration | Apache Airflow | Standard industrie, DAGs Python, UI intégrée |
| Monitoring | Prometheus + Grafana | Stack standard, alerting intégré |
| Conteneurisation | Docker Compose | Reproductibilité, déploiement simplifié |

---

## 3. Typologie des Données

### 3.1 Données structurées (SQL)
- **Steam player counts** : schéma fixe (app_id, player_count, timestamp)
- **Twitch game rankings** : schéma tabulaire
- Tables Gold agrégées (trending_games, sentiment_summary)

### 3.2 Données semi-structurées (JSON)
- Réponses API Twitch, YouTube, Reddit (JSON)
- Logs applicatifs (JSON structuré)
- Kafka messages (JSON sérialisé)

### 3.3 Données non structurées (texte)
- Commentaires Reddit (texte libre)
- Commentaires YouTube
- Reviews Steam (texte + note)
- Titles de posts et vidéos

### 3.4 Données temps réel (streaming)
- Stream viewers Twitch (polling 60s → Kafka → Spark Streaming)
- Kick live streams (polling 120s)
- Trending score temps réel (fenêtre glissante 5 min)

### 3.5 Données batch
- ETL Bronze → Silver (horaire)
- ETL Silver → Gold (horaire)
- ML training (quotidien)
- Sentiment analysis (horaire)

---

## 4. Diagramme de Flux de Données (Data Flow)

```
 ┌──────────┐    HTTP/API     ┌────────────┐    Produce     ┌───────┐
 │  Twitch  │ ──────────────→ │  Twitch    │ ─────────────→ │       │
 │  API     │    (polling)    │  Producer  │   (JSON)       │       │
 └──────────┘                 └────────────┘                │       │
                                                            │       │
 ┌──────────┐    PRAW         ┌────────────┐    Produce     │       │
 │  Reddit  │ ──────────────→ │  Reddit    │ ─────────────→ │ KAFKA │
 │  API     │                 │  Producer  │                │       │
 └──────────┘                 └────────────┘                │ (9    │
                                                            │topics)│
 ┌──────────┐    REST         ┌────────────┐    Produce     │       │
 │ YouTube  │ ──────────────→ │  YouTube   │ ─────────────→ │       │
 │  API     │                 │  Producer  │                │       │
 └──────────┘                 └────────────┘                │       │
                                                            │       │
 ┌──────────┐    REST         ┌────────────┐    Produce     │       │
 │  Steam   │ ──────────────→ │  Steam     │ ─────────────→ │       │
 │  API     │                 │  Producer  │                └───┬───┘
 └──────────┘                 └────────────┘                    │
                                                                │
                                                    ┌───────────┴──────────┐
                                                    │                      │
                                                    ▼                      ▼
                                            ┌──────────────┐      ┌──────────────┐
                                            │    Spark      │      │    Spark     │
                                            │  Streaming    │      │   Batch      │
                                            └──────┬───────┘      └──────┬───────┘
                                                   │                      │
                                                   ▼                      │
                                            ┌──────────────┐              │
                                            │   BRONZE     │ ◄────────────┘
                                            │ (raw Delta)  │
                                            └──────┬───────┘
                                                   │ Silver ETL
                                                   ▼
                                            ┌──────────────┐
                                            │   SILVER     │
                                            │  (cleaned)   │
                                            └──────┬───────┘
                                                   │ Gold ETL + Analytics
                                                   ▼
                                            ┌──────────────┐
                                            │    GOLD      │
                                            │ (analytics)  │
                                            └──────┬───────┘
                                                   │
                                        ┌──────────┼──────────┐
                                        ▼          ▼          ▼
                                   Streamlit    FastAPI    Power BI
```

---

## 5. Diagramme des Composants

```
┌─────────────────────────────────────────────────────────────────────┐
│                        GameSight Analytics                          │
│                                                                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌──────────┐ │
│  │  config/     │  │  ingestion/ │  │  processing/ │  │ storage/ │ │
│  │             │  │             │  │             │  │          │ │
│  │ settings.py │←─│ kafka_setup │←─│ spark_sess  │←─│ delta_   │ │
│  │             │  │ producers/  │  │ streaming/  │  │ lake.py  │ │
│  │             │  │ • twitch    │  │ batch/      │  │ schemas/ │ │
│  │             │  │ • reddit    │  │ • silver_etl│  │ • bronze │ │
│  │             │  │ • youtube   │  │ • gold_etl  │  │ • silver │ │
│  │             │  │ • steam     │  │             │  │ • gold   │ │
│  │             │  │ • kick      │  │             │  │          │ │
│  └─────────────┘  └─────────────┘  └─────────────┘  └──────────┘ │
│                                                                     │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────┐ ┌──────────┐ │
│  │  analytics/  │  │  serving/   │  │orchestration/│ │governance│ │
│  │             │  │             │  │             │ │          │ │
│  │ sentiment   │  │ dashboard/  │  │ dags/       │ │ catalog  │ │
│  │ trending    │  │ • app.py    │  │ • ingestion │ │ quality  │ │
│  │ influencer  │  │ • pages/    │  │ • batch     │ │          │ │
│  │ prediction  │  │ api/        │  │ • ml_train  │ │          │ │
│  │             │  │ • main.py   │  │             │ │          │ │
│  └─────────────┘  └─────────────┘  └──────────────┘ └──────────┘ │
│                                                                     │
│  ┌─────────────┐  ┌─────────────┐                                  │
│  │ monitoring/  │  │   tests/    │                                  │
│  │             │  │             │                                  │
│  │ health_check│  │ test_ingest │                                  │
│  │ prometheus  │  │ test_analyt │                                  │
│  └─────────────┘  └─────────────┘                                  │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 6. Diagramme d'Infrastructure

```
┌───────────────────────────────────────────────────────────────────┐
│                    Docker Compose Network                         │
│                      (gamesight)                                  │
│                                                                   │
│  ┌──────────┐      ┌──────────┐      ┌──────────────────┐       │
│  │Zookeeper │◄────→│  Kafka   │◄────→│    Kafka UI      │       │
│  │  :2181   │      │  :9092   │      │    :8080         │       │
│  └──────────┘      │  :29092  │      └──────────────────┘       │
│                     └──────────┘                                  │
│                                                                   │
│  ┌──────────────────────────────────┐                            │
│  │         Apache Spark             │                            │
│  │  ┌────────────┐ ┌─────────────┐  │                            │
│  │  │   Master   │ │   Worker    │  │                            │
│  │  │   :7077    │ │  (2 cores,  │  │                            │
│  │  │   :8081    │ │   2GB RAM)  │  │                            │
│  │  └────────────┘ └─────────────┘  │                            │
│  └──────────────────────────────────┘                            │
│                                                                   │
│  ┌──────────────────────────────────┐                            │
│  │         Apache Airflow           │                            │
│  │  ┌────────────┐ ┌─────────────┐  │                            │
│  │  │ Webserver  │ │  Scheduler  │  │                            │
│  │  │  :8082     │ │             │  │                            │
│  │  └────────────┘ └─────────────┘  │                            │
│  └──────────────────────────────────┘                            │
│                                                                   │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐    │
│  │PostgreSQL│  │Prometheus│  │ Grafana  │  │  Streamlit   │    │
│  │  :5432   │  │  :9090   │  │  :3000   │  │  :8501       │    │
│  └──────────┘  └──────────┘  └──────────┘  └──────────────┘    │
│                                                                   │
│  Volume: pgdata (PostgreSQL persistent storage)                   │
│  Volume: ./data/delta_lake (Delta Lake persistent storage)        │
└───────────────────────────────────────────────────────────────────┘
```

---

## 7. Architecture Data Détaillée

### 7.1 Data Ingestion
- **5 producteurs Kafka** (Twitch, Reddit, YouTube, Steam, Kick)
- **9 topics Kafka** dédiés par type de données
- Sérialisation JSON, clé par identifiant unique
- Polling avec intervalles configurables (60s – 300s)

### 7.2 Data Lake (Medallion Architecture)

| Couche | Contenu | Tables | Qualité |
|--------|---------|--------|---------|
| **Bronze** | Données brutes, telles qu'ingérées | 9 tables | Aucun nettoyage |
| **Silver** | Dédupliqué, typé, enrichi | 7 tables | Schéma appliqué, nulls gérés |
| **Gold** | Agrégé, prêt pour dashboards/ML | 5 tables | Validé par quality checks |

### 7.3 ETL Pipelines
- **Bronze → Silver** : déduplication, casting de types, parsing de timestamps, calcul d'engagement rate
- **Silver → Gold** : agrégations par jeu, calcul du trending score, sentiment aggregation

### 7.4 Orchestration (Airflow)
- **ingestion_dag** : toutes les 10 minutes
- **batch_processing_dag** : toutes les heures (Silver ETL → Gold ETL → Analytics)
- **ml_training_dag** : quotidien (train + predict)

### 7.5 Monitoring
- **Prometheus** : métriques custom (events ingested, latency, table sizes)
- **Grafana** : dashboards de monitoring
- **Health checks** : vérification Kafka, Delta Lake, Spark

### 7.6 Gouvernance
- **Data Catalog** : métadonnées pour chaque table (schéma, lineage, freshness)
- **Data Quality** : règles de validation (NOT NULL, unicité, min rows)
- **Delta Lake** : versioning automatique (time travel)

### 7.7 Sécurité
- Variables d'environnement pour les secrets (pas de clés en dur)
- `.env` exclu du versioning (.gitignore)
- CORS configuré sur l'API
- Docker network isolé

### 7.8 API / Exposition des Données
- **Streamlit** : dashboard interactif (5 pages)
- **FastAPI** : REST API avec documentation Swagger
- **Power BI** : connecteurs vers Delta Lake / API

---

## 8. Justifications Techniques

### Pourquoi Kafka plutôt que RabbitMQ ?
- Kafka gère nativement le streaming haute performance
- Intégration native avec Spark Structured Streaming
- Persistance des messages (replay possible)

### Pourquoi Delta Lake plutôt que Parquet brut ?
- Transactions ACID
- Schema enforcement & evolution
- Time travel (audit, rollback)
- OPTIMIZE + VACUUM pour les performances

### Pourquoi PySpark plutôt que Pandas ?
- Traitement distribué sur de gros volumes
- API unifiée streaming + batch
- Intégration native Delta Lake

### Pourquoi Streamlit plutôt que Dash/Flask ?
- Prototypage ultra-rapide
- Code Python pur, pas de HTML/JS
- Intégration native avec Plotly
- Adapté à une démonstration académique

### Pourquoi VADER + TextBlob ?
- VADER est optimisé pour le texte des réseaux sociaux
- TextBlob fournit un score de polarité complémentaire
- Léger, pas besoin de GPU

---

## 9. Métriques Clés

### Trending Score
```
TrendingScore = 0.35 × viewer_growth
              + 0.25 × reddit_mentions_growth
              + 0.20 × youtube_engagement
              + 0.20 × steam_player_growth
```

### Influencer Impact Score
```
impact_score = 0.4 × total_viewers
             + 0.3 × avg_viewer_count
             + 0.2 × unique_games × 100
             + 0.1 × total_streams × 10
```

### Sentiment Labels
- **Positive** : VADER compound ≥ 0.05
- **Negative** : VADER compound ≤ -0.05
- **Neutral** : entre -0.05 et 0.05

---

## 10. Ports des Services

| Service | Port | URL |
|---------|------|-----|
| Kafka | 9092 | localhost:9092 |
| Kafka UI | 8080 | http://localhost:8080 |
| Spark Master UI | 8081 | http://localhost:8081 |
| Airflow | 8082 | http://localhost:8082 |
| Streamlit | 8501 | http://localhost:8501 |
| FastAPI | 8000 | http://localhost:8000/docs |
| Grafana | 3000 | http://localhost:3000 |
| Prometheus | 9090 | http://localhost:9090 |
| PostgreSQL | 5432 | localhost:5432 |

# GameSight Analytics – Product Backlog & User Stories

## Product Backlog

| ID | Epic | User Story | Priority | Sprint | Status |
|----|------|------------|----------|--------|--------|
| US-01 | Architecture | En tant qu'architecte data, je veux concevoir l'architecture globale du SI Data | P0 | Sprint 0 | Done |
| US-02 | Architecture | En tant qu'architecte, je veux définir la Medallion Architecture (Bronze/Silver/Gold) | P0 | Sprint 0 | Done |
| US-03 | Architecture | En tant que DevOps, je veux conteneuriser tous les services avec Docker Compose | P0 | Sprint 0 | Done |
| US-04 | Ingestion | En tant que data engineer, je veux collecter les données Twitch en temps réel | P0 | Sprint 1 | Done |
| US-05 | Ingestion | En tant que data engineer, je veux collecter les données Reddit (posts + commentaires) | P0 | Sprint 1 | Done |
| US-06 | Ingestion | En tant que data engineer, je veux collecter les données YouTube (vidéos + commentaires) | P1 | Sprint 1 | Done |
| US-07 | Ingestion | En tant que data engineer, je veux collecter les données Steam (players + reviews) | P1 | Sprint 1 | Done |
| US-08 | Ingestion | En tant que data engineer, je veux collecter les données Kick streaming | P2 | Sprint 1 | Done |
| US-09 | Ingestion | En tant que data engineer, je veux configurer Kafka avec 9 topics dédiés | P0 | Sprint 1 | Done |
| US-10 | Processing | En tant que data engineer, je veux un stream processor Spark qui écrit en Bronze | P0 | Sprint 2 | Done |
| US-11 | Processing | En tant que data engineer, je veux un détecteur de trending en temps réel | P1 | Sprint 2 | Done |
| US-12 | ETL | En tant que data engineer, je veux un ETL Bronze → Silver (nettoyage, dédup) | P0 | Sprint 2 | Done |
| US-13 | ETL | En tant que data engineer, je veux un ETL Silver → Gold (agrégations) | P0 | Sprint 2 | Done |
| US-14 | Analytics | En tant que data analyst, je veux un score de trending composite multi-source | P0 | Sprint 3 | Done |
| US-15 | Analytics | En tant que data analyst, je veux une analyse de sentiment NLP sur les commentaires | P0 | Sprint 3 | Done |
| US-16 | Analytics | En tant que data analyst, je veux mesurer l'impact des streamers sur la popularité | P1 | Sprint 3 | Done |
| US-17 | ML | En tant que data scientist, je veux entraîner un modèle de prédiction de popularité | P1 | Sprint 3 | Done |
| US-18 | Dashboard | En tant qu'utilisateur, je veux un dashboard overview avec les KPIs principaux | P0 | Sprint 4 | Done |
| US-19 | Dashboard | En tant qu'utilisateur, je veux voir le classement des jeux en tendance | P0 | Sprint 4 | Done |
| US-20 | Dashboard | En tant qu'utilisateur, je veux voir l'analyse de sentiment par jeu | P1 | Sprint 4 | Done |
| US-21 | Dashboard | En tant qu'utilisateur, je veux voir le classement des influenceurs | P1 | Sprint 4 | Done |
| US-22 | Dashboard | En tant qu'utilisateur, je veux voir les prédictions ML de popularité | P1 | Sprint 4 | Done |
| US-23 | API | En tant que développeur, je veux une API REST pour accéder aux analytics | P1 | Sprint 4 | Done |
| US-24 | Orchestration | En tant que DevOps, je veux des DAGs Airflow pour l'ingestion automatique | P0 | Sprint 5 | Done |
| US-25 | Orchestration | En tant que DevOps, je veux des DAGs Airflow pour les ETL batch | P0 | Sprint 5 | Done |
| US-26 | Orchestration | En tant que DevOps, je veux un DAG Airflow pour l'entraînement ML quotidien | P1 | Sprint 5 | Done |
| US-27 | Monitoring | En tant que DevOps, je veux des métriques Prometheus pour suivre le système | P1 | Sprint 5 | Done |
| US-28 | Monitoring | En tant que DevOps, je veux un health check global du système | P1 | Sprint 5 | Done |
| US-29 | Governance | En tant que data steward, je veux un catalogue de métadonnées pour toutes les tables | P1 | Sprint 5 | Done |
| US-30 | Governance | En tant que data steward, je veux des règles de qualité automatisées | P2 | Sprint 5 | Done |
| US-31 | Testing | En tant que développeur, je veux des tests unitaires pour l'ingestion | P1 | Sprint 5 | Done |
| US-32 | Testing | En tant que développeur, je veux des tests unitaires pour les analytics | P1 | Sprint 5 | Done |
| US-33 | Documentation | En tant qu'architecte, je veux un dossier d'architecture complet | P0 | Sprint 5 | Done |

---

## Sprint Breakdown

### Sprint 0 – Cadrage & Vision Architecture (1 semaine)
- **Objectif** : Définir l'architecture, le backlog, les choix techniques
- **Livrables** : Architecture doc, Backlog, Docker Compose, Config
- User Stories: US-01, US-02, US-03

### Sprint 1 – Data Ingestion (1 semaine)
- **Objectif** : Connexion à toutes les sources de données via Kafka
- **Livrables** : 5 producers, Kafka setup, 9 topics
- User Stories: US-04 à US-09

### Sprint 2 – Processing & ETL (1 semaine)
- **Objectif** : Pipeline complet de traitement des données
- **Livrables** : Stream processor, Silver ETL, Gold ETL
- User Stories: US-10 à US-13

### Sprint 3 – Analytics & ML (1 semaine)
- **Objectif** : Modules d'analytique et modèles ML
- **Livrables** : Trending score, Sentiment, Influencer, Prediction
- User Stories: US-14 à US-17

### Sprint 4 – Serving Layer (1 semaine)
- **Objectif** : Dashboards et API
- **Livrables** : Streamlit (5 pages), FastAPI
- User Stories: US-18 à US-23

### Sprint 5 – Orchestration, Monitoring, Governance (1 semaine)
- **Objectif** : Production readiness
- **Livrables** : Airflow DAGs, Prometheus, Data catalog, Tests, Documentation
- User Stories: US-24 à US-33

---

## Definition of Done

Chaque User Story est considérée "Done" quand :
1. Le code est écrit et fonctionnel
2. La documentation est à jour
3. Les tests passent
4. Le code est intégré dans le projet
5. La fonctionnalité est démontrable

---

## Rétrospective Template

### What went well?
- Architecture modulaire permet le développement parallèle
- Kafka comme broker central simplifie l'intégration
- Delta Lake Medallion structure clairement le flux de données

### What could be improved?
- Ajouter plus de tests d'intégration
- Améliorer la gestion d'erreurs dans les producers
- Ajouter des alertes automatiques (Firebase/email)

### Action items
- Implémenter des tests end-to-end
- Configurer des alertes Grafana
- Ajouter un module Discord pour les notifications

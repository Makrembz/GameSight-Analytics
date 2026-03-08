@echo off
echo ============================================
echo Pulling all Docker images for GameSight Analytics
echo ============================================

:: Zookeeper
echo Pulling Zookeeper...
docker pull confluentinc/cp-zookeeper:7.5.0

:: Kafka
echo Pulling Kafka...
docker pull confluentinc/cp-kafka:7.5.0

:: Kafka UI
echo Pulling Kafka UI...
docker pull provectuslabs/kafka-ui:latest

:: PostgreSQL
echo Pulling PostgreSQL...
docker pull postgres:16

:: Spark Master
echo Pulling Spark Master...
docker pull bitnamilegacy/spark:3.5.0

:: Spark Worker
echo Pulling Spark Worker...
docker pull bitnamilegacy/spark:3.5.0

:: Airflow Webserver
echo Pulling Airflow Webserver...
docker pull apache/airflow:2.8.0-python3.11

:: Airflow Scheduler
echo Pulling Airflow Scheduler...
docker pull apache/airflow:2.8.0-python3.11

:: Prometheus
echo Pulling Prometheus...
docker pull prom/prometheus:v2.48.0

:: Grafana
echo Pulling Grafana...
docker pull grafana/grafana:10.2.0

echo ============================================
echo All images pulled successfully!
echo ============================================
pause
"""
GameSight Analytics – Airflow DAG: Batch Processing
=====================================================
Runs the Bronze → Silver → Gold ETL pipeline on a schedule.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "gamesight",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def run_silver_etl():
    from processing.batch.silver_etl import SilverETL
    SilverETL().run_all()


def run_gold_etl():
    from processing.batch.gold_etl import GoldETL
    GoldETL().run_all()


def run_trending_score():
    from analytics.trending import TrendingScoreBuilder
    TrendingScoreBuilder().compute()


def run_sentiment_analysis():
    from analytics.sentiment import SentimentAnalyzer
    SentimentAnalyzer().analyse()


def run_influencer_analysis():
    from analytics.influencer import InfluencerAnalyzer
    InfluencerAnalyzer().compute()


with DAG(
    dag_id="gamesight_batch_processing",
    default_args=default_args,
    description="Bronze → Silver → Gold ETL + analytics",
    schedule_interval="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["batch", "etl", "gamesight"],
) as dag:

    silver = PythonOperator(task_id="silver_etl", python_callable=run_silver_etl)
    gold = PythonOperator(task_id="gold_etl", python_callable=run_gold_etl)
    trending = PythonOperator(task_id="trending_score", python_callable=run_trending_score)
    sentiment = PythonOperator(task_id="sentiment_analysis", python_callable=run_sentiment_analysis)
    influencer = PythonOperator(task_id="influencer_analysis", python_callable=run_influencer_analysis)

    silver >> gold >> [trending, sentiment, influencer]

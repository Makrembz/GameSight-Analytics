"""
GameSight Analytics – Airflow DAG: ML Model Training
======================================================
Trains prediction models daily on fresh Gold data.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "gamesight",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


def train_and_predict():
    from analytics.prediction import PopularityPredictor
    predictor = PopularityPredictor()
    metrics = predictor.train()
    predictor.predict()
    return metrics


with DAG(
    dag_id="gamesight_ml_training",
    default_args=default_args,
    description="Train popularity prediction models and generate forecasts",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ml", "prediction", "gamesight"],
) as dag:

    ml_task = PythonOperator(
        task_id="train_and_predict",
        python_callable=train_and_predict,
    )

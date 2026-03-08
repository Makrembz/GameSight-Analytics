"""
GameSight Analytics – Airflow DAG: Data Ingestion
===================================================
Triggers all Kafka producers on a schedule so data is
continuously collected from external APIs.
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


def run_twitch_producer():
    """Run one cycle of the Twitch producer."""
    import asyncio
    from ingestion.producers.twitch_producer import TwitchProducer
    producer = TwitchProducer()
    games = asyncio.run(producer.fetch_top_games())
    producer.publish_games(games)
    streams = asyncio.run(producer.fetch_top_streams())
    producer.publish_streams(streams)
    producer.close()


def run_reddit_producer():
    from ingestion.producers.reddit_producer import RedditProducer
    producer = RedditProducer()
    from config.settings import RedditConfig
    for sub in RedditConfig.SUBREDDITS:
        posts = producer.fetch_hot_posts(sub)
        producer.publish_posts(posts)
        for post in posts[:3]:
            comments = producer.fetch_comments(post["post_id"])
            producer.publish_comments(comments)
    producer.close()


def run_youtube_producer():
    from ingestion.producers.youtube_producer import YouTubeProducer
    producer = YouTubeProducer()
    from config.settings import YouTubeConfig
    for query in YouTubeConfig.SEARCH_QUERIES:
        videos = producer.search_videos(query)
        producer.publish_videos(videos)
        for video in videos[:3]:
            comments = producer.fetch_comments(video["video_id"])
            producer.publish_comments(comments)
    producer.close()


def run_steam_producer():
    from ingestion.producers.steam_producer import SteamProducer, DEFAULT_APP_IDS
    producer = SteamProducer()
    for app_id in DEFAULT_APP_IDS:
        rec = producer.fetch_player_count(app_id)
        if rec:
            details = producer.fetch_app_details(app_id)
            if details:
                rec["game_name"] = details["name"]
                rec["genres"] = details.get("genres", [])
            producer.publish_player_counts([rec])
        reviews = producer.fetch_reviews(app_id)
        producer.publish_reviews(reviews)
    producer.close()


with DAG(
    dag_id="gamesight_ingestion",
    default_args=default_args,
    description="Collects data from Twitch, Reddit, YouTube, Steam",
    schedule_interval="*/10 * * * *",  # every 10 minutes
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ingestion", "gamesight"],
) as dag:

    twitch_task = PythonOperator(task_id="ingest_twitch", python_callable=run_twitch_producer)
    reddit_task = PythonOperator(task_id="ingest_reddit", python_callable=run_reddit_producer)
    youtube_task = PythonOperator(task_id="ingest_youtube", python_callable=run_youtube_producer)
    steam_task = PythonOperator(task_id="ingest_steam", python_callable=run_steam_producer)

    # All producers can run in parallel
    [twitch_task, reddit_task, youtube_task, steam_task]

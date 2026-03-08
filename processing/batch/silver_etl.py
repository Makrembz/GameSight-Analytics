"""
GameSight Analytics – Bronze → Silver ETL
===========================================
Reads raw data from Bronze, cleans / deduplicates / enriches,
and writes to the Silver layer.
"""

import logging
import os
from pyspark.sql import DataFrame, functions as F
from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.batch.silver_etl")


class SilverETL:
    """Transforms Bronze tables into Silver (cleaned) tables."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-SilverETL")
        self.dlm = DeltaLakeManager(self.spark)

    def _bronze_table_exists(self, table_name: str) -> bool:
        """Check if a Bronze table exists before attempting to read it."""
        path = f"data/delta_lake/bronze/{table_name}"
        return os.path.exists(path)

    def _safe_transform(self, table_name: str, transform_func) -> None:
        """Safely execute a transform function, skipping if table doesn't exist."""
        if self._bronze_table_exists(table_name):
            try:
                transform_func()
            except Exception as e:
                logger.warning(f"Failed to transform {table_name}: {e}")
        else:
            logger.info(f"Skipping {table_name} (Bronze table does not exist)")

    # ── Twitch Streams ───────────────────────────────────────────

    def transform_twitch_streams(self) -> None:
        df = self.dlm.read_bronze("twitch_streams")
        silver = (
            df
            .dropDuplicates(["stream_id", "ingested_at"])
            .withColumn("started_at", F.to_timestamp("started_at"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .filter(F.col("viewer_count").isNotNull())
            .filter(F.col("game_name").isNotNull())
            .select(
                "stream_id", "user_name", "game_name", "title",
                "viewer_count", "language", "started_at", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "twitch_streams")
        logger.info("Silver twitch_streams written (%d rows)", silver.count())

    # ── Reddit Posts ─────────────────────────────────────────────

    def transform_reddit_posts(self) -> None:
        df = self.dlm.read_bronze("reddit_posts")
        silver = (
            df
            .dropDuplicates(["post_id"])
            .withColumn("created_at", F.to_timestamp("created_utc"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumn("title_lower", F.lower(F.col("title")))
            .filter(F.col("score").isNotNull())
            .select(
                "post_id", "subreddit", "title", "selftext",
                "score", "upvote_ratio", "num_comments",
                "author", "created_at", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "reddit_posts")
        logger.info("Silver reddit_posts written (%d rows)", silver.count())

    # ── Reddit Comments ──────────────────────────────────────────

    def transform_reddit_comments(self) -> None:
        df = self.dlm.read_bronze("reddit_comments")
        silver = (
            df
            .dropDuplicates(["comment_id"])
            .withColumn("created_at", F.to_timestamp("created_utc"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumnRenamed("body", "text")
            .withColumnRenamed("post_id", "parent_id")
            .withColumn("source", F.lit("reddit"))
            .select(
                "comment_id", "source", "parent_id", "text",
                "score", "author", "created_at", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "comments_reddit")
        logger.info("Silver comments_reddit written (%d rows)", silver.count())

    # ── YouTube Videos ───────────────────────────────────────────

    def transform_youtube_videos(self) -> None:
        df = self.dlm.read_bronze("youtube_videos")
        silver = (
            df
            .dropDuplicates(["video_id"])
            .withColumn("published_at", F.to_timestamp("published_at"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumn(
                "engagement_rate",
                (F.col("like_count") + F.col("comment_count"))
                / F.greatest(F.col("view_count"), F.lit(1)),
            )
            .select(
                "video_id", "title", "channel_title", "published_at",
                "view_count", "like_count", "comment_count",
                "engagement_rate", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "youtube_videos")
        logger.info("Silver youtube_videos written (%d rows)", silver.count())

    # ── YouTube Comments ─────────────────────────────────────────

    def transform_youtube_comments(self) -> None:
        df = self.dlm.read_bronze("youtube_comments")
        silver = (
            df
            .dropDuplicates(["comment_id"])
            .withColumn("created_at", F.to_timestamp("published_at"))
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumnRenamed("video_id", "parent_id")
            .withColumnRenamed("like_count", "score")
            .withColumn("source", F.lit("youtube"))
            .select(
                "comment_id", "source", "parent_id", "text",
                "score", "author", "created_at", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "comments_youtube")
        logger.info("Silver comments_youtube written (%d rows)", silver.count())

    # ── Steam Players ────────────────────────────────────────────

    def transform_steam_players(self) -> None:
        df = self.dlm.read_bronze("steam_players")
        silver = (
            df
            .dropDuplicates(["app_id", "ingested_at"])
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .filter(F.col("player_count").isNotNull())
            .select(
                "app_id", "game_name", "player_count",
                "genres", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "steam_players")
        logger.info("Silver steam_players written (%d rows)", silver.count())

    # ── Steam Reviews ────────────────────────────────────────────

    def transform_steam_reviews(self) -> None:
        df = self.dlm.read_bronze("steam_reviews")
        silver = (
            df
            .dropDuplicates(["review_id"])
            .withColumn(
                "created_at",
                F.from_unixtime("timestamp_created").cast("timestamp"),
            )
            .withColumn("ingested_at", F.to_timestamp("ingested_at"))
            .withColumnRenamed("review_text", "text")
            .withColumn("parent_id", F.col("app_id").cast("string"))
            .withColumn("source", F.lit("steam"))
            .withColumn("score", F.when(F.col("voted_up"), 1).otherwise(-1))
            .withColumnRenamed("author_steamid", "author")
            .select(
                F.col("review_id").alias("comment_id"),
                "source", "parent_id", "text",
                "score", "author", "created_at", "ingested_at",
            )
        )
        self.dlm.write_silver(silver, "comments_steam")
        logger.info("Silver comments_steam written (%d rows)", silver.count())

    # ── Run all ──────────────────────────────────────────────────

    def run_all(self) -> None:
        logger.info("Starting Silver ETL …")
        self._safe_transform("twitch_streams", self.transform_twitch_streams)
        self._safe_transform("reddit_posts", self.transform_reddit_posts)
        self._safe_transform("reddit_comments", self.transform_reddit_comments)
        self._safe_transform("youtube_videos", self.transform_youtube_videos)
        self._safe_transform("youtube_comments", self.transform_youtube_comments)
        self._safe_transform("steam_players", self.transform_steam_players)
        self._safe_transform("steam_reviews", self.transform_steam_reviews)
        logger.info("Silver ETL complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    SilverETL().run_all()

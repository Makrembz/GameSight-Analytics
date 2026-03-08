"""
GameSight Analytics – Trending Score Computation
==================================================
Batch job that computes the composite trending score
described in the project specification:

    TrendingScore =
        0.35 × viewer_growth
      + 0.25 × reddit_mentions_growth
      + 0.20 × youtube_engagement
      + 0.20 × steam_player_growth
"""

import logging
from pyspark.sql import functions as F

from config.settings import TrendingScoreConfig
from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.analytics.trending")


class TrendingScoreBuilder:
    """Builds the Gold trending_games table."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-Trending")
        self.dlm = DeltaLakeManager(self.spark)

    def compute(self) -> None:
        # ── Twitch viewers ───────────────────────────────────────
        try:
            twitch = (
                self.dlm.read_silver("twitch_streams")
                .groupBy("game_name")
                .agg(
                    F.sum("viewer_count").alias("total_viewers"),
                    F.count("*").alias("stream_count"),
                    F.avg("viewer_count").alias("avg_viewers"),
                    F.max("viewer_count").alias("peak_viewers"),
                )
            )
        except Exception:
            logger.warning("Twitch Silver not available")
            twitch = self.spark.createDataFrame([], "game_name STRING, total_viewers INT, stream_count INT, avg_viewers DOUBLE, peak_viewers INT")

        # ── Reddit mentions ──────────────────────────────────────
        try:
            reddit = (
                self.dlm.read_silver("reddit_posts")
                .groupBy("subreddit")
                .agg(
                    F.count("*").alias("reddit_mentions"),
                    F.avg("score").alias("reddit_avg_score"),
                    F.sum("num_comments").alias("reddit_total_comments"),
                )
                .withColumnRenamed("subreddit", "game_name")
            )
        except Exception:
            logger.warning("Reddit Silver not available")
            reddit = self.spark.createDataFrame([], "game_name STRING, reddit_mentions INT, reddit_avg_score DOUBLE, reddit_total_comments INT")

        # ── YouTube engagement ───────────────────────────────────
        try:
            youtube = (
                self.dlm.read_silver("youtube_videos")
                .agg(
                    F.sum("view_count").alias("youtube_total_views"),
                    F.avg("engagement_rate").alias("youtube_avg_engagement"),
                    F.count("*").alias("youtube_video_count"),
                )
                .withColumn("_key", F.lit(1))
            )
        except Exception:
            logger.warning("YouTube Silver not available")
            youtube = self.spark.createDataFrame(
                [(0, 0.0, 0, 1)],
                "youtube_total_views INT, youtube_avg_engagement DOUBLE, youtube_video_count INT, _key INT",
            )

        # ── Steam players ────────────────────────────────────────
        try:
            steam = (
                self.dlm.read_silver("steam_players")
                .groupBy("game_name")
                .agg(
                    F.max("player_count").alias("steam_player_count"),
                    F.first("genres").alias("genres"),
                )
            )
        except Exception:
            logger.warning("Steam Silver not available")
            steam = self.spark.createDataFrame([], "game_name STRING, steam_player_count INT, genres ARRAY<STRING>")

        # ── Join & score ─────────────────────────────────────────
        trending = (
            twitch
            .join(reddit, on="game_name", how="full_outer")
            .join(steam, on="game_name", how="full_outer")
            .crossJoin(youtube)
            .fillna(0)
            .withColumn(
                "trending_score",
                (
                    F.coalesce(F.col("total_viewers"), F.lit(0)) * TrendingScoreConfig.VIEWER_GROWTH_WEIGHT
                    + F.coalesce(F.col("reddit_mentions"), F.lit(0)) * 10 * TrendingScoreConfig.REDDIT_MENTIONS_WEIGHT
                    + F.coalesce(F.col("youtube_avg_engagement"), F.lit(0)) * 1000 * TrendingScoreConfig.YOUTUBE_ENGAGEMENT_WEIGHT
                    + F.coalesce(F.col("steam_player_count"), F.lit(0)) * TrendingScoreConfig.STEAM_PLAYER_GROWTH_WEIGHT
                ).cast("float"),
            )
            .withColumn("computed_at", F.current_timestamp())
            .orderBy(F.col("trending_score").desc())
            .drop("_key")
        )

        self.dlm.write_gold(trending, "trending_games")
        logger.info("Trending scores computed and saved to Gold")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    TrendingScoreBuilder().compute()

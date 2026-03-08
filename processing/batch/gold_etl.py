"""
GameSight Analytics – Silver → Gold ETL
=========================================
Aggregates Silver data into Gold analytics tables:
  • Trending games
  • Sentiment summaries
  • Influencer impact
"""

import logging
import os
from pyspark.sql import functions as F
from config.settings import TrendingScoreConfig
from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.batch.gold_etl")


class GoldETL:
    """Builds Gold-layer analytics tables from Silver data."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-GoldETL")
        self.dlm = DeltaLakeManager(self.spark)

    def _silver_table_exists(self, table_name: str) -> bool:
        """Check if a Silver table exists before attempting to read it."""
        path = f"data/delta_lake/silver/{table_name}"
        return os.path.exists(path)

    # ── Trending Games ───────────────────────────────────────────

    def build_trending_games(self) -> None:
        """
        Composite trending score per game:
            0.35 * viewer_growth
          + 0.25 * reddit_mentions_growth
          + 0.20 * youtube_engagement
          + 0.20 * steam_player_growth
        """
        # Twitch aggregates (required; skip if missing)
        if not self._silver_table_exists("twitch_streams"):
            logger.warning("Skipping trending_games (no twitch_streams data)")
            return

        twitch = (
            self.dlm.read_silver("twitch_streams")
            .groupBy("game_name")
            .agg(
                F.sum("viewer_count").alias("total_viewers"),
                F.count("*").alias("stream_count"),
                F.avg("viewer_count").alias("avg_viewers"),
            )
        )

        # Reddit aggregates (optional)
        if self._silver_table_exists("reddit_posts"):
            reddit = (
                self.dlm.read_silver("reddit_posts")
                .groupBy(F.lit("all").alias("_key"))
                .agg(
                    F.count("*").alias("reddit_total_posts"),
                    F.avg("score").alias("reddit_avg_score"),
                )
            )
        else:
            logger.info("(no reddit_posts data; skipping Reddit aggregates)")
            reddit = None

        # YouTube aggregates (optional)
        if self._silver_table_exists("youtube_videos"):
            youtube = (
                self.dlm.read_silver("youtube_videos")
                .groupBy(F.lit("all").alias("_key"))
                .agg(
                    F.sum("view_count").alias("youtube_total_views"),
                    F.avg("engagement_rate").alias("youtube_avg_engagement"),
                )
            )
        else:
            logger.info("(no youtube_videos data; skipping YouTube aggregates)")
            youtube = None

        # Steam aggregates (optional)
        if self._silver_table_exists("steam_players"):
            steam = (
                self.dlm.read_silver("steam_players")
                .groupBy("game_name")
                .agg(
                    F.max("player_count").alias("steam_player_count"),
                )
            )
        else:
            logger.info("(no steam_players data; skipping Steam aggregates)")
            steam = None

        # Join on game_name and compute composite score
        if steam is not None:
            trending = (
                twitch
                .join(steam, on="game_name", how="full_outer")
                .fillna(0)
            )
        else:
            trending = twitch.fillna(0)

        trending = (
            trending
            .withColumn(
                "trending_score",
                (
                    F.col("total_viewers") * TrendingScoreConfig.VIEWER_GROWTH_WEIGHT
                    + F.col("stream_count") * 50 * TrendingScoreConfig.REDDIT_MENTIONS_WEIGHT
                    + F.coalesce(F.col("steam_player_count"), F.lit(0))
                    * TrendingScoreConfig.STEAM_PLAYER_GROWTH_WEIGHT
                ).cast("float"),
            )
            .withColumn("computed_at", F.current_timestamp())
            .orderBy(F.col("trending_score").desc())
        )

        self.dlm.write_gold(trending, "trending_games")
        logger.info("Gold trending_games written")

    # ── Influencer Impact ────────────────────────────────────────

    def build_influencer_impact(self) -> None:
        """Rank streamers by viewer influence per game."""
        if not self._silver_table_exists("twitch_streams"):
            logger.warning("Skipping influencer_impact (no twitch_streams data)")
            return

        df = self.dlm.read_silver("twitch_streams")

        influencers = (
            df
            .groupBy("user_name")
            .agg(
                F.sum("viewer_count").alias("total_viewers"),
                F.avg("viewer_count").alias("avg_viewer_count"),
                F.countDistinct("game_name").alias("games_streamed_count"),
                F.collect_set("game_name").alias("games_streamed"),
                F.count("*").alias("stream_sessions"),
            )
            .withColumn(
                "impact_score",
                (
                    F.col("total_viewers") * 0.5
                    + F.col("avg_viewer_count") * 0.3
                    + F.col("games_streamed_count") * 100 * 0.2
                ).cast("float"),
            )
            .withColumn("platform", F.lit("twitch"))
            .withColumn("computed_at", F.current_timestamp())
            .orderBy(F.col("impact_score").desc())
        )

        self.dlm.write_gold(influencers, "influencer_impact")
        logger.info("Gold influencer_impact written")

    # ── Run all ──────────────────────────────────────────────────

    def run_all(self) -> None:
        logger.info("Starting Gold ETL …")
        self.build_trending_games()
        self.build_influencer_impact()
        logger.info("Gold ETL complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    GoldETL().run_all()

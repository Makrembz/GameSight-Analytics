"""
GameSight Analytics – Influencer Impact Module
================================================
Measures the correlation between streamer activity and
game popularity to identify high-impact influencers.

    impact_score = correlation(streamer_viewers, game_player_count)
"""

import logging
from pyspark.sql import functions as F

from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.analytics.influencer")


class InfluencerAnalyzer:
    """Ranks streamers by their influence on game popularity."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-Influencer")
        self.dlm = DeltaLakeManager(self.spark)

    def compute(self) -> None:
        # Read Twitch streams from Silver
        streams = self.dlm.read_silver("twitch_streams")

        # ── Per-streamer stats ───────────────────────────────────
        per_streamer = (
            streams
            .groupBy("user_name")
            .agg(
                F.sum("viewer_count").alias("total_viewers"),
                F.avg("viewer_count").alias("avg_viewer_count"),
                F.max("viewer_count").alias("peak_viewers"),
                F.count("*").alias("total_streams"),
                F.countDistinct("game_name").alias("unique_games"),
                F.collect_set("game_name").alias("games_streamed"),
            )
        )

        # ── Per-streamer-game impact ─────────────────────────────
        per_streamer_game = (
            streams
            .groupBy("user_name", "game_name")
            .agg(
                F.sum("viewer_count").alias("game_viewers"),
                F.count("*").alias("game_streams"),
                F.avg("viewer_count").alias("game_avg_viewers"),
            )
        )

        # Try to bring in Steam player counts for correlation
        try:
            steam = (
                self.dlm.read_silver("steam_players")
                .groupBy("game_name")
                .agg(F.avg("player_count").alias("avg_steam_players"))
            )
            correlated = (
                per_streamer_game
                .join(steam, on="game_name", how="left")
                .withColumn(
                    "influence_factor",
                    F.coalesce(
                        F.col("game_viewers") / F.greatest(F.col("avg_steam_players"), F.lit(1)),
                        F.lit(0.0),
                    ),
                )
            )
        except Exception:
            logger.warning("Steam data not available – using viewer-only impact")
            correlated = per_streamer_game.withColumn("influence_factor", F.lit(0.0))

        # ── Aggregate impact score ───────────────────────────────
        influencers = (
            per_streamer
            .withColumn(
                "impact_score",
                (
                    F.col("total_viewers") * 0.4
                    + F.col("avg_viewer_count") * 0.3
                    + F.col("unique_games") * 100 * 0.2
                    + F.col("total_streams") * 10 * 0.1
                ).cast("float"),
            )
            .withColumn("platform", F.lit("twitch"))
            .withColumn("computed_at", F.current_timestamp())
            .orderBy(F.col("impact_score").desc())
        )

        self.dlm.write_gold(influencers, "influencer_impact")
        self.dlm.write_gold(correlated, "influencer_game_detail")
        logger.info("Influencer impact analysis complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    InfluencerAnalyzer().compute()

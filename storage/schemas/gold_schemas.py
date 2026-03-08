"""
GameSight Analytics – Gold-layer Schemas
==========================================
Analytics-ready, aggregated tables for dashboards and ML.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, ArrayType, TimestampType,
)


# ── Trending Games ───────────────────────────────────────────────

GOLD_TRENDING_GAMES = StructType([
    StructField("game_name", StringType(), False),
    StructField("trending_score", FloatType()),
    StructField("total_viewers", IntegerType()),
    StructField("stream_count", IntegerType()),
    StructField("reddit_mentions", IntegerType()),
    StructField("reddit_avg_score", FloatType()),
    StructField("youtube_views", IntegerType()),
    StructField("youtube_engagement", FloatType()),
    StructField("steam_player_count", IntegerType()),
    StructField("genres", ArrayType(StringType())),
    StructField("computed_at", TimestampType()),
])


# ── Sentiment Summary ────────────────────────────────────────────

GOLD_SENTIMENT = StructType([
    StructField("game_name", StringType(), False),
    StructField("source", StringType()),
    StructField("positive_pct", FloatType()),
    StructField("neutral_pct", FloatType()),
    StructField("negative_pct", FloatType()),
    StructField("total_comments", IntegerType()),
    StructField("avg_compound_score", FloatType()),
    StructField("top_positive_keywords", ArrayType(StringType())),
    StructField("top_negative_keywords", ArrayType(StringType())),
    StructField("computed_at", TimestampType()),
])


# ── Influencer Impact ────────────────────────────────────────────

GOLD_INFLUENCER = StructType([
    StructField("streamer_name", StringType(), False),
    StructField("platform", StringType()),
    StructField("total_viewers", IntegerType()),
    StructField("games_streamed", ArrayType(StringType())),
    StructField("impact_score", FloatType()),
    StructField("avg_viewer_count", IntegerType()),
    StructField("computed_at", TimestampType()),
])


# ── Popularity Prediction ────────────────────────────────────────

GOLD_PREDICTION = StructType([
    StructField("game_name", StringType(), False),
    StructField("predicted_score", FloatType()),
    StructField("confidence", FloatType()),
    StructField("features_used", ArrayType(StringType())),
    StructField("model_version", StringType()),
    StructField("predicted_at", TimestampType()),
])

"""
GameSight Analytics – Silver-layer Schemas & Transformations
==============================================================
Cleaned, deduplicated, and enriched data ready for analytics.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, BooleanType, ArrayType, TimestampType, LongType,
)


# ── Silver schemas (typed & cleaned) ─────────────────────────────

SILVER_TWITCH_STREAMS = StructType([
    StructField("stream_id", StringType(), False),
    StructField("user_name", StringType()),
    StructField("game_name", StringType()),
    StructField("title", StringType()),
    StructField("viewer_count", IntegerType()),
    StructField("language", StringType()),
    StructField("started_at", TimestampType()),
    StructField("ingested_at", TimestampType()),
])

SILVER_REDDIT_POSTS = StructType([
    StructField("post_id", StringType(), False),
    StructField("subreddit", StringType()),
    StructField("title", StringType()),
    StructField("selftext", StringType()),
    StructField("score", IntegerType()),
    StructField("upvote_ratio", FloatType()),
    StructField("num_comments", IntegerType()),
    StructField("author", StringType()),
    StructField("created_at", TimestampType()),
    StructField("ingested_at", TimestampType()),
])

SILVER_YOUTUBE_VIDEOS = StructType([
    StructField("video_id", StringType(), False),
    StructField("title", StringType()),
    StructField("channel_title", StringType()),
    StructField("published_at", TimestampType()),
    StructField("view_count", IntegerType()),
    StructField("like_count", IntegerType()),
    StructField("comment_count", IntegerType()),
    StructField("engagement_rate", FloatType()),
    StructField("ingested_at", TimestampType()),
])

SILVER_STEAM_PLAYERS = StructType([
    StructField("app_id", IntegerType(), False),
    StructField("game_name", StringType()),
    StructField("player_count", IntegerType()),
    StructField("genres", ArrayType(StringType())),
    StructField("ingested_at", TimestampType()),
])

SILVER_COMMENTS = StructType([
    StructField("comment_id", StringType(), False),
    StructField("source", StringType()),
    StructField("parent_id", StringType()),
    StructField("text", StringType()),
    StructField("score", IntegerType()),
    StructField("author", StringType()),
    StructField("created_at", TimestampType()),
    StructField("ingested_at", TimestampType()),
])

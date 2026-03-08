"""
GameSight Analytics – Bronze-layer Schemas
============================================
Raw data schemas exactly as they arrive from the producers.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, BooleanType, ArrayType, LongType,
)


# ── Twitch ───────────────────────────────────────────────────────

BRONZE_TWITCH_STREAMS = StructType([
    StructField("stream_id", StringType(), False),
    StructField("user_id", StringType()),
    StructField("user_name", StringType()),
    StructField("game_id", StringType()),
    StructField("game_name", StringType()),
    StructField("title", StringType()),
    StructField("viewer_count", IntegerType()),
    StructField("language", StringType()),
    StructField("started_at", StringType()),
    StructField("tags", ArrayType(StringType())),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

BRONZE_TWITCH_GAMES = StructType([
    StructField("game_id", StringType(), False),
    StructField("game_name", StringType()),
    StructField("box_art_url", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])


# ── Reddit ───────────────────────────────────────────────────────

BRONZE_REDDIT_POSTS = StructType([
    StructField("post_id", StringType(), False),
    StructField("subreddit", StringType()),
    StructField("title", StringType()),
    StructField("selftext", StringType()),
    StructField("score", IntegerType()),
    StructField("upvote_ratio", FloatType()),
    StructField("num_comments", IntegerType()),
    StructField("author", StringType()),
    StructField("created_utc", StringType()),
    StructField("url", StringType()),
    StructField("permalink", StringType()),
    StructField("is_self", BooleanType()),
    StructField("flair", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

BRONZE_REDDIT_COMMENTS = StructType([
    StructField("comment_id", StringType(), False),
    StructField("post_id", StringType()),
    StructField("subreddit", StringType()),
    StructField("body", StringType()),
    StructField("score", IntegerType()),
    StructField("author", StringType()),
    StructField("created_utc", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])


# ── YouTube ──────────────────────────────────────────────────────

BRONZE_YOUTUBE_VIDEOS = StructType([
    StructField("video_id", StringType(), False),
    StructField("title", StringType()),
    StructField("description", StringType()),
    StructField("channel_id", StringType()),
    StructField("channel_title", StringType()),
    StructField("published_at", StringType()),
    StructField("view_count", IntegerType()),
    StructField("like_count", IntegerType()),
    StructField("comment_count", IntegerType()),
    StructField("search_query", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

BRONZE_YOUTUBE_COMMENTS = StructType([
    StructField("comment_id", StringType(), False),
    StructField("video_id", StringType()),
    StructField("author", StringType()),
    StructField("text", StringType()),
    StructField("like_count", IntegerType()),
    StructField("published_at", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])


# ── Steam ────────────────────────────────────────────────────────

BRONZE_STEAM_PLAYERS = StructType([
    StructField("app_id", IntegerType(), False),
    StructField("player_count", IntegerType()),
    StructField("game_name", StringType()),
    StructField("genres", ArrayType(StringType())),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

BRONZE_STEAM_REVIEWS = StructType([
    StructField("review_id", StringType(), False),
    StructField("app_id", IntegerType()),
    StructField("author_steamid", StringType()),
    StructField("voted_up", BooleanType()),
    StructField("review_text", StringType()),
    StructField("votes_up", IntegerType()),
    StructField("votes_funny", IntegerType()),
    StructField("playtime_at_review", IntegerType()),
    StructField("timestamp_created", LongType()),
    StructField("language", StringType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])


# ── Kick ─────────────────────────────────────────────────────────

BRONZE_KICK_STREAMS = StructType([
    StructField("stream_id", StringType(), False),
    StructField("channel_slug", StringType()),
    StructField("channel_name", StringType()),
    StructField("title", StringType()),
    StructField("viewer_count", IntegerType()),
    StructField("language", StringType()),
    StructField("category", StringType()),
    StructField("is_live", BooleanType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

"""
GameSight Analytics – Data Catalog (Metadata Management)
=========================================================
Tracks metadata for every Delta table: schema, lineage,
freshness, row counts and quality rules.
"""

import logging
from datetime import datetime, timezone
from dataclasses import dataclass, field

logger = logging.getLogger("gamesight.governance.catalog")


@dataclass
class TableMetadata:
    """Describes a single Delta table."""
    name: str
    layer: str                       # bronze | silver | gold
    description: str = ""
    source: str = ""                 # e.g. "twitch", "reddit"
    schema_fields: list[str] = field(default_factory=list)
    primary_key: str = ""
    refresh_frequency: str = ""      # e.g. "real-time", "hourly", "daily"
    owner: str = "GameSight Team"
    created_at: str = ""
    last_updated: str = ""
    row_count: int = 0
    quality_rules: list[str] = field(default_factory=list)


# ── Pre-defined catalog ──────────────────────────────────────────

DATA_CATALOG: list[TableMetadata] = [
    # Bronze
    TableMetadata(
        name="twitch_streams", layer="bronze",
        description="Raw live-stream snapshots from Twitch API",
        source="twitch",
        schema_fields=["stream_id", "user_name", "game_name", "viewer_count", "language", "started_at", "tags", "ingested_at"],
        primary_key="stream_id",
        refresh_frequency="real-time (60 s)",
        quality_rules=["stream_id NOT NULL", "viewer_count >= 0"],
    ),
    TableMetadata(
        name="reddit_posts", layer="bronze",
        description="Hot posts from gaming subreddits",
        source="reddit",
        schema_fields=["post_id", "subreddit", "title", "score", "num_comments", "author", "created_utc", "ingested_at"],
        primary_key="post_id",
        refresh_frequency="real-time (120 s)",
        quality_rules=["post_id NOT NULL", "score IS NOT NULL"],
    ),
    TableMetadata(
        name="youtube_videos", layer="bronze",
        description="Gaming video metadata & engagement metrics",
        source="youtube",
        schema_fields=["video_id", "title", "channel_title", "view_count", "like_count", "comment_count", "published_at", "ingested_at"],
        primary_key="video_id",
        refresh_frequency="real-time (300 s)",
    ),
    TableMetadata(
        name="steam_players", layer="bronze",
        description="Current player counts per Steam app",
        source="steam",
        schema_fields=["app_id", "player_count", "game_name", "genres", "ingested_at"],
        primary_key="app_id",
        refresh_frequency="real-time (180 s)",
    ),
    # Silver
    TableMetadata(
        name="twitch_streams", layer="silver",
        description="Deduplicated & typed Twitch stream data",
        source="twitch",
        refresh_frequency="hourly (batch)",
    ),
    TableMetadata(
        name="reddit_posts", layer="silver",
        description="Cleaned Reddit posts with parsed timestamps",
        source="reddit",
        refresh_frequency="hourly (batch)",
    ),
    TableMetadata(
        name="comments_reddit", layer="silver",
        description="Unified Reddit comments (text, score, author)",
        source="reddit",
        refresh_frequency="hourly (batch)",
    ),
    TableMetadata(
        name="comments_youtube", layer="silver",
        description="Unified YouTube comments",
        source="youtube",
        refresh_frequency="hourly (batch)",
    ),
    TableMetadata(
        name="comments_steam", layer="silver",
        description="Unified Steam reviews as comments",
        source="steam",
        refresh_frequency="hourly (batch)",
    ),
    # Gold
    TableMetadata(
        name="trending_games", layer="gold",
        description="Composite trending scores per game",
        refresh_frequency="hourly",
    ),
    TableMetadata(
        name="sentiment_summary", layer="gold",
        description="Positive / neutral / negative sentiment per source",
        refresh_frequency="hourly",
    ),
    TableMetadata(
        name="influencer_impact", layer="gold",
        description="Streamer impact scores and rankings",
        refresh_frequency="hourly",
    ),
    TableMetadata(
        name="popularity_predictions", layer="gold",
        description="ML-predicted trending scores",
        refresh_frequency="daily",
    ),
]


def print_catalog() -> None:
    """Pretty-print the data catalog."""
    for t in DATA_CATALOG:
        print(f"[{t.layer.upper():6s}] {t.name:30s}  — {t.description}")


if __name__ == "__main__":
    print_catalog()

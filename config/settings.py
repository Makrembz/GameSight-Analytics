# ============================================
# GameSight Analytics - Configuration
# ============================================
"""
Central configuration module.
Loads environment variables and provides typed config objects.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env file from project root
PROJECT_ROOT = Path(__file__).parent.parent
load_dotenv(PROJECT_ROOT / ".env")


# ------------------------------------------------------------------
# Twitch
# ------------------------------------------------------------------
class TwitchConfig:
    CLIENT_ID: str = os.getenv("TWITCH_CLIENT_ID", "")
    CLIENT_SECRET: str = os.getenv("TWITCH_CLIENT_SECRET", "")
    TOP_GAMES_LIMIT: int = 20
    TOP_STREAMS_LIMIT: int = 100
    POLL_INTERVAL_SEC: int = 60  # seconds between API polls


# ------------------------------------------------------------------
# Reddit
# ------------------------------------------------------------------
class RedditConfig:
    CLIENT_ID: str = os.getenv("REDDIT_CLIENT_ID", "")
    CLIENT_SECRET: str = os.getenv("REDDIT_CLIENT_SECRET", "")
    USER_AGENT: str = os.getenv("REDDIT_USER_AGENT", "GameSightAnalytics/1.0")
    SUBREDDITS: list[str] = [
        "gaming", "pcgaming", "Games", "gamedev",
        "Steam", "leagueoflegends", "valorant",
        "Overwatch", "apexlegends", "FortNiteBR",
    ]
    POST_LIMIT: int = 50
    POLL_INTERVAL_SEC: int = 120


# ------------------------------------------------------------------
# YouTube
# ------------------------------------------------------------------
class YouTubeConfig:
    API_KEY: str = os.getenv("YOUTUBE_API_KEY", "")
    SEARCH_QUERIES: list[str] = [
        "new game trailer 2026", "trending game gameplay",
        "game review", "upcoming games",
    ]
    MAX_RESULTS: int = 25
    POLL_INTERVAL_SEC: int = 300


# ------------------------------------------------------------------
# Steam
# ------------------------------------------------------------------
class SteamConfig:
    API_KEY: str = os.getenv("STEAM_API_KEY", "")
    TOP_GAMES_URL: str = "https://api.steampowered.com/ISteamChartsService/GetMostPlayedGames/v1/"
    PLAYER_COUNT_URL: str = "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"
    APP_DETAILS_URL: str = "https://store.steampowered.com/api/appdetails"
    POLL_INTERVAL_SEC: int = 180


# ------------------------------------------------------------------
# Kafka
# ------------------------------------------------------------------
class KafkaConfig:
    BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "gamesight-consumer-group")

    # Topic names
    TOPIC_TWITCH_STREAMS: str = "gamesight.twitch.streams"
    TOPIC_TWITCH_GAMES: str = "gamesight.twitch.games"
    TOPIC_REDDIT_POSTS: str = "gamesight.reddit.posts"
    TOPIC_REDDIT_COMMENTS: str = "gamesight.reddit.comments"
    TOPIC_YOUTUBE_VIDEOS: str = "gamesight.youtube.videos"
    TOPIC_YOUTUBE_COMMENTS: str = "gamesight.youtube.comments"
    TOPIC_STEAM_PLAYERS: str = "gamesight.steam.players"
    TOPIC_STEAM_REVIEWS: str = "gamesight.steam.reviews"
    TOPIC_KICK_STREAMS: str = "gamesight.kick.streams"

    ALL_TOPICS: list[str] = [
        TOPIC_TWITCH_STREAMS, TOPIC_TWITCH_GAMES,
        TOPIC_REDDIT_POSTS, TOPIC_REDDIT_COMMENTS,
        TOPIC_YOUTUBE_VIDEOS, TOPIC_YOUTUBE_COMMENTS,
        TOPIC_STEAM_PLAYERS, TOPIC_STEAM_REVIEWS,
        TOPIC_KICK_STREAMS,
    ]


# ------------------------------------------------------------------
# Spark & Delta Lake
# ------------------------------------------------------------------
class SparkConfig:
    MASTER: str = os.getenv("SPARK_MASTER", "local[*]")
    APP_NAME: str = os.getenv("SPARK_APP_NAME", "GameSightAnalytics")
    SHUFFLE_PARTITIONS: int = 8
    LOG_LEVEL: str = "WARN"


class DeltaLakeConfig:
    BASE_PATH: str = os.getenv("DELTA_LAKE_PATH", str(PROJECT_ROOT / "data" / "delta_lake"))
    BRONZE_PATH: str = os.getenv("BRONZE_PATH", str(PROJECT_ROOT / "data" / "delta_lake" / "bronze"))
    SILVER_PATH: str = os.getenv("SILVER_PATH", str(PROJECT_ROOT / "data" / "delta_lake" / "silver"))
    GOLD_PATH: str = os.getenv("GOLD_PATH", str(PROJECT_ROOT / "data" / "delta_lake" / "gold"))
    CHECKPOINT_PATH: str = str(PROJECT_ROOT / "data" / "checkpoints")


# ------------------------------------------------------------------
# Trending Score Weights
# ------------------------------------------------------------------
class TrendingScoreConfig:
    VIEWER_GROWTH_WEIGHT: float = 0.35
    REDDIT_MENTIONS_WEIGHT: float = 0.25
    YOUTUBE_ENGAGEMENT_WEIGHT: float = 0.20
    STEAM_PLAYER_GROWTH_WEIGHT: float = 0.20


# ------------------------------------------------------------------
# Database
# ------------------------------------------------------------------
class DatabaseConfig:
    HOST: str = os.getenv("POSTGRES_HOST", "localhost")
    PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
    DB: str = os.getenv("POSTGRES_DB", "gamesight")
    USER: str = os.getenv("POSTGRES_USER", "gamesight_user")
    PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "")

    @property
    def connection_string(self) -> str:
        return f"postgresql://{self.USER}:{self.PASSWORD}@{self.HOST}:{self.PORT}/{self.DB}"

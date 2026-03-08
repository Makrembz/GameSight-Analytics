"""
GameSight Analytics – Real-Time Stream Processor
==================================================
Consumes all Kafka topics via Spark Structured Streaming,
applies light transformations, and writes them into the
Bronze layer of the Delta Lake (raw zone).
"""

import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    TimestampType, BooleanType, ArrayType, FloatType,
)

from config.settings import KafkaConfig, DeltaLakeConfig
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.processing.stream")


# ── Schemas ──────────────────────────────────────────────────────

TWITCH_STREAM_SCHEMA = StructType([
    StructField("stream_id", StringType()),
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

REDDIT_POST_SCHEMA = StructType([
    StructField("post_id", StringType()),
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

YOUTUBE_VIDEO_SCHEMA = StructType([
    StructField("video_id", StringType()),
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

STEAM_PLAYER_SCHEMA = StructType([
    StructField("app_id", IntegerType()),
    StructField("player_count", IntegerType()),
    StructField("game_name", StringType()),
    StructField("genres", ArrayType(StringType())),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])


# ── Stream Processor ─────────────────────────────────────────────

class StreamProcessor:
    """
    Reads from Kafka topics in real time and writes raw data
    to the Bronze layer in Delta Lake format.
    """

    def __init__(self):
        self.spark = get_spark_session("GameSight-StreamProcessor")

    def _read_kafka_stream(self, topic: str) -> DataFrame:
        """Create a streaming DataFrame from a Kafka topic."""
        return (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KafkaConfig.BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "topic", "timestamp")
        )

    def _parse_json(self, df: DataFrame, schema: StructType) -> DataFrame:
        """Parse the JSON value column using the given schema."""
        return (
            df
            .select(
                F.col("key"),
                F.from_json(F.col("value"), schema).alias("data"),
                F.col("topic"),
                F.col("timestamp").alias("kafka_timestamp"),
            )
            .select("key", "data.*", "topic", "kafka_timestamp")
            .withColumn("processing_time", F.current_timestamp())
        )

    def _write_to_bronze(
        self,
        df: DataFrame,
        table_name: str,
        checkpoint_suffix: str,
    ) -> None:
        """Write a streaming DataFrame to the Bronze Delta layer."""
        output_path = f"{DeltaLakeConfig.BRONZE_PATH}/{table_name}"
        checkpoint_path = f"{DeltaLakeConfig.CHECKPOINT_PATH}/bronze/{checkpoint_suffix}"

        query = (
            df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
            .trigger(processingTime="30 seconds")
            .start(output_path)
        )
        logger.info("Streaming query started: %s → %s", table_name, output_path)
        return query

    # ── Per-topic pipelines ──────────────────────────────────────

    def process_twitch_streams(self):
        raw = self._read_kafka_stream(KafkaConfig.TOPIC_TWITCH_STREAMS)
        parsed = self._parse_json(raw, TWITCH_STREAM_SCHEMA)
        return self._write_to_bronze(parsed, "twitch_streams", "twitch_streams")

    def process_reddit_posts(self):
        raw = self._read_kafka_stream(KafkaConfig.TOPIC_REDDIT_POSTS)
        parsed = self._parse_json(raw, REDDIT_POST_SCHEMA)
        return self._write_to_bronze(parsed, "reddit_posts", "reddit_posts")

    def process_youtube_videos(self):
        raw = self._read_kafka_stream(KafkaConfig.TOPIC_YOUTUBE_VIDEOS)
        parsed = self._parse_json(raw, YOUTUBE_VIDEO_SCHEMA)
        return self._write_to_bronze(parsed, "youtube_videos", "youtube_videos")

    def process_steam_players(self):
        raw = self._read_kafka_stream(KafkaConfig.TOPIC_STEAM_PLAYERS)
        parsed = self._parse_json(raw, STEAM_PLAYER_SCHEMA)
        return self._write_to_bronze(parsed, "steam_players", "steam_players")

    # ── Start all streams ────────────────────────────────────────

    def start_all(self) -> None:
        """Launch all streaming queries and await termination."""
        queries = [
            self.process_twitch_streams(),
            self.process_reddit_posts(),
            self.process_youtube_videos(),
            self.process_steam_players(),
        ]
        logger.info("All %d streaming queries running", len(queries))
        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    processor = StreamProcessor()
    processor.start_all()

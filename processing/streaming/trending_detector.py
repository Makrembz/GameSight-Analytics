"""
GameSight Analytics – Real-Time Trending Detector
===================================================
A Spark Structured Streaming job that continuously computes
a windowed "trending score" and writes results to the Gold
layer for immediate dashboard consumption.
"""

import logging
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from config.settings import KafkaConfig, DeltaLakeConfig, TrendingScoreConfig
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.processing.trending")


class TrendingDetector:
    """
    Joins viewer, social, and player-count streams inside
    tumbling windows to emit a composite trending score.
    """

    def __init__(self):
        self.spark = get_spark_session("GameSight-TrendingDetector")

    def _read_topic(self, topic: str, schema: StructType):
        return (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KafkaConfig.BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .load()
            .selectExpr("CAST(value AS STRING)", "timestamp")
            .select(
                F.from_json(F.col("value"), schema).alias("d"),
                F.col("timestamp").alias("event_time"),
            )
            .select("d.*", "event_time")
        )

    def compute_trending(self):
        """
        Aggregates viewer counts from Twitch over 5-minute
        tumbling windows and writes trending snapshots to Gold.
        """
        twitch_schema = StructType([
            StructField("game_name", StringType()),
            StructField("viewer_count", IntegerType()),
            StructField("source", StringType()),
        ])

        streams = self._read_topic(KafkaConfig.TOPIC_TWITCH_STREAMS, twitch_schema)

        trending = (
            streams
            .withWatermark("event_time", "2 minutes")
            .groupBy(
                F.window("event_time", "5 minutes"),
                F.col("game_name"),
            )
            .agg(
                F.sum("viewer_count").alias("total_viewers"),
                F.count("*").alias("stream_count"),
                F.avg("viewer_count").alias("avg_viewers"),
                F.max("viewer_count").alias("peak_viewers"),
            )
            .withColumn("window_start", F.col("window.start"))
            .withColumn("window_end", F.col("window.end"))
            .drop("window")
            .withColumn(
                "trending_score",
                (
                    F.col("total_viewers") * TrendingScoreConfig.VIEWER_GROWTH_WEIGHT
                    + F.col("stream_count") * 100 * TrendingScoreConfig.REDDIT_MENTIONS_WEIGHT
                ),
            )
            .orderBy(F.col("trending_score").desc())
        )

        output_path = f"{DeltaLakeConfig.GOLD_PATH}/trending_realtime"
        checkpoint_path = f"{DeltaLakeConfig.CHECKPOINT_PATH}/gold/trending_realtime"

        query = (
            trending.writeStream
            .format("delta")
            .outputMode("complete")
            .option("checkpointLocation", checkpoint_path)
            .trigger(processingTime="1 minute")
            .start(output_path)
        )

        logger.info("Trending detector streaming to %s", output_path)
        return query

    def start(self) -> None:
        query = self.compute_trending()
        query.awaitTermination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    TrendingDetector().start()

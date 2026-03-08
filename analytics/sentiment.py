"""
GameSight Analytics – Sentiment Analysis Module
=================================================
Runs VADER / TextBlob sentiment analysis on all collected
comments (Reddit, YouTube, Steam reviews) and writes the
results to the Gold layer.
"""

import logging
import os
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import FloatType, StringType, StructType, StructField

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from textblob import TextBlob

from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.analytics.sentiment")


# ── UDFs ─────────────────────────────────────────────────────────

_vader = SentimentIntensityAnalyzer()

SENTIMENT_SCHEMA = StructType([
    StructField("compound", FloatType()),
    StructField("positive", FloatType()),
    StructField("neutral", FloatType()),
    StructField("negative", FloatType()),
    StructField("label", StringType()),
])


def _vader_scores(text: str) -> tuple:
    if not text:
        return (0.0, 0.0, 0.0, 0.0, "neutral")
    scores = _vader.polarity_scores(text)
    label = (
        "positive" if scores["compound"] >= 0.05
        else "negative" if scores["compound"] <= -0.05
        else "neutral"
    )
    return (
        float(scores["compound"]),
        float(scores["pos"]),
        float(scores["neu"]),
        float(scores["neg"]),
        label,
    )


def _textblob_polarity(text: str) -> float:
    if not text:
        return 0.0
    return float(TextBlob(text).sentiment.polarity)


class SentimentAnalyzer:
    """Batch sentiment analysis on Silver comments."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-Sentiment")
        self.dlm = DeltaLakeManager(self.spark)

        # Register UDFs
        self.vader_udf = F.udf(_vader_scores, SENTIMENT_SCHEMA)
        self.textblob_udf = F.udf(_textblob_polarity, FloatType())

    def _silver_table_exists(self, table_name: str) -> bool:
        """Check if a Silver table exists."""
        path = f"data/delta_lake/silver/{table_name}"
        return os.path.exists(path)

    def _load_all_comments(self) -> DataFrame:
        """Union all Silver comment tables. Return None if none exist."""
        sources = ["comments_reddit", "comments_youtube", "comments_steam"]
        dfs = []
        for src in sources:
            try:
                if self._silver_table_exists(src):
                    dfs.append(self.dlm.read_silver(src))
                else:
                    logger.info("Silver table %s does not exist — skipping", src)
            except Exception as e:
                logger.warning("Failed to load Silver table %s: %s", src, str(e))
        
        if not dfs:
            logger.warning("No Silver comment tables available")
            return None
        
        return dfs[0].unionByName(dfs[1:][0] if len(dfs) > 1 else dfs[0], allowMissingColumns=True)

    def analyse(self) -> None:
        """Run sentiment analysis and write Gold table. Skip if no comment data."""
        comments = self._load_all_comments()
        
        # If no comment tables available, skip sentiment analysis
        if comments is None:
            logger.info("Skipping sentiment analysis — no comment data available yet")
            logger.info("Once Reddit/YouTube/Steam comments are collected, sentiment analysis will populate Gold tables")
            return

        enriched = (
            comments
            .withColumn("vader", self.vader_udf(F.col("text")))
            .select(
                "*",
                F.col("vader.compound").alias("vader_compound"),
                F.col("vader.positive").alias("vader_pos"),
                F.col("vader.neutral").alias("vader_neu"),
                F.col("vader.negative").alias("vader_neg"),
                F.col("vader.label").alias("sentiment_label"),
            )
            .withColumn("textblob_polarity", self.textblob_udf(F.col("text")))
            .drop("vader")
        )

        # Per-game / per-source aggregation
        summary = (
            enriched
            .groupBy("source")
            .agg(
                F.count("*").alias("total_comments"),
                F.avg("vader_compound").alias("avg_compound_score"),
                (
                    F.sum(F.when(F.col("sentiment_label") == "positive", 1).otherwise(0))
                    / F.count("*") * 100
                ).alias("positive_pct"),
                (
                    F.sum(F.when(F.col("sentiment_label") == "neutral", 1).otherwise(0))
                    / F.count("*") * 100
                ).alias("neutral_pct"),
                (
                    F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0))
                    / F.count("*") * 100
                ).alias("negative_pct"),
            )
            .withColumn("computed_at", F.current_timestamp())
        )

        # Save detailed comments with sentiment
        self.dlm.write_gold(enriched, "sentiment_comments")
        # Save aggregate summary
        self.dlm.write_gold(summary, "sentiment_summary")
        logger.info("Sentiment analysis complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    SentimentAnalyzer().analyse()

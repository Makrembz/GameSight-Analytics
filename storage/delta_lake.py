"""
GameSight Analytics – Delta Lake Manager
==========================================
Provides helpers for reading / writing / maintaining Delta
tables in the Medallion Architecture (Bronze → Silver → Gold).
"""

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from delta.tables import DeltaTable

from config.settings import DeltaLakeConfig
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.storage.delta")


class DeltaLakeManager:
    """Utility class wrapping common Delta Lake operations."""

    def __init__(self, spark: SparkSession | None = None):
        self.spark = spark or get_spark_session()
        self._ensure_dirs()

    @staticmethod
    def _ensure_dirs() -> None:
        for p in (
            DeltaLakeConfig.BRONZE_PATH,
            DeltaLakeConfig.SILVER_PATH,
            DeltaLakeConfig.GOLD_PATH,
            DeltaLakeConfig.CHECKPOINT_PATH,
        ):
            Path(p).mkdir(parents=True, exist_ok=True)

    # ── Read helpers ─────────────────────────────────────────────

    def read_bronze(self, table: str) -> DataFrame:
        path = f"{DeltaLakeConfig.BRONZE_PATH}/{table}"
        return self.spark.read.format("delta").load(path)

    def read_silver(self, table: str) -> DataFrame:
        path = f"{DeltaLakeConfig.SILVER_PATH}/{table}"
        return self.spark.read.format("delta").load(path)

    def read_gold(self, table: str) -> DataFrame:
        path = f"{DeltaLakeConfig.GOLD_PATH}/{table}"
        return self.spark.read.format("delta").load(path)

    # ── Write helpers ────────────────────────────────────────────

    def write_bronze(self, df: DataFrame, table: str, mode: str = "append") -> None:
        path = f"{DeltaLakeConfig.BRONZE_PATH}/{table}"
        df.write.format("delta").mode(mode).option("mergeSchema", "true").save(path)
        logger.info("Wrote [bronze] %s  (%s)", table, mode)

    def write_silver(self, df: DataFrame, table: str, mode: str = "overwrite") -> None:
        path = f"{DeltaLakeConfig.SILVER_PATH}/{table}"
        df.write.format("delta").mode(mode).option("mergeSchema", "true").save(path)
        logger.info("Wrote [silver] %s  (%s)", table, mode)

    def write_gold(self, df: DataFrame, table: str, mode: str = "overwrite") -> None:
        path = f"{DeltaLakeConfig.GOLD_PATH}/{table}"
        df.write.format("delta").mode(mode).option("mergeSchema", "true").save(path)
        logger.info("Wrote [gold] %s  (%s)", table, mode)

    # ── Upsert (merge) helper ────────────────────────────────────

    def upsert(
        self,
        new_data: DataFrame,
        layer: str,
        table: str,
        merge_keys: list[str],
    ) -> None:
        """Merge *new_data* into an existing Delta table."""
        path_map = {
            "bronze": DeltaLakeConfig.BRONZE_PATH,
            "silver": DeltaLakeConfig.SILVER_PATH,
            "gold": DeltaLakeConfig.GOLD_PATH,
        }
        path = f"{path_map[layer]}/{table}"

        if not DeltaTable.isDeltaTable(self.spark, path):
            new_data.write.format("delta").mode("overwrite").save(path)
            logger.info("Created new Delta table at %s", path)
            return

        dt = DeltaTable.forPath(self.spark, path)
        condition = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)

        (
            dt.alias("target")
            .merge(new_data.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Upserted [%s] %s on keys %s", layer, table, merge_keys)

    # ── Maintenance ──────────────────────────────────────────────

    def vacuum(self, layer: str, table: str, retention_hours: int = 168) -> None:
        """Remove old files from a Delta table."""
        path_map = {
            "bronze": DeltaLakeConfig.BRONZE_PATH,
            "silver": DeltaLakeConfig.SILVER_PATH,
            "gold": DeltaLakeConfig.GOLD_PATH,
        }
        path = f"{path_map[layer]}/{table}"
        dt = DeltaTable.forPath(self.spark, path)
        dt.vacuum(retention_hours)
        logger.info("Vacuumed [%s] %s (retention=%dh)", layer, table, retention_hours)

    def optimize(self, layer: str, table: str) -> None:
        """Run OPTIMIZE (compaction) on a Delta table."""
        path_map = {
            "bronze": DeltaLakeConfig.BRONZE_PATH,
            "silver": DeltaLakeConfig.SILVER_PATH,
            "gold": DeltaLakeConfig.GOLD_PATH,
        }
        path = f"{path_map[layer]}/{table}"
        self.spark.sql(f"OPTIMIZE delta.`{path}`")
        logger.info("Optimized [%s] %s", layer, table)

    def history(self, layer: str, table: str) -> DataFrame:
        """Return the Delta table history."""
        path_map = {
            "bronze": DeltaLakeConfig.BRONZE_PATH,
            "silver": DeltaLakeConfig.SILVER_PATH,
            "gold": DeltaLakeConfig.GOLD_PATH,
        }
        path = f"{path_map[layer]}/{table}"
        dt = DeltaTable.forPath(self.spark, path)
        return dt.history()

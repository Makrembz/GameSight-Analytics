"""
GameSight Analytics – Data Quality Rules
==========================================
Uses Great Expectations-style validation logic for each
Delta table layer.
"""

import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.governance.quality")


@dataclass
class QualityResult:
    table: str
    layer: str
    check: str
    passed: bool
    detail: str = ""


class DataQualityChecker:
    """
    Runs validation checks against Delta tables and returns
    a report of pass / fail for each rule.
    """

    def __init__(self):
        self.spark = get_spark_session("GameSight-Quality")
        self.dlm = DeltaLakeManager(self.spark)

    def _not_null(self, df: DataFrame, column: str) -> bool:
        return df.filter(F.col(column).isNull()).count() == 0

    def _positive(self, df: DataFrame, column: str) -> bool:
        return df.filter(F.col(column) < 0).count() == 0

    def _row_count_min(self, df: DataFrame, minimum: int) -> bool:
        return df.count() >= minimum

    def _no_duplicates(self, df: DataFrame, key: str) -> bool:
        total = df.count()
        distinct = df.select(key).distinct().count()
        return total == distinct

    # ── Run all checks ───────────────────────────────────────────

    def run(self) -> list[QualityResult]:
        results: list[QualityResult] = []

        checks = [
            # (layer, table, check_name, lambda)
            ("bronze", "twitch_streams", "stream_id_not_null", lambda df: self._not_null(df, "stream_id")),
            ("bronze", "twitch_streams", "viewer_count_positive", lambda df: self._positive(df, "viewer_count")),
            ("bronze", "reddit_posts", "post_id_not_null", lambda df: self._not_null(df, "post_id")),
            ("silver", "twitch_streams", "no_duplicate_streams", lambda df: self._no_duplicates(df, "stream_id")),
            ("silver", "reddit_posts", "no_duplicate_posts", lambda df: self._no_duplicates(df, "post_id")),
            ("gold", "trending_games", "min_1_game", lambda df: self._row_count_min(df, 1)),
        ]

        for layer, table, check_name, check_fn in checks:
            try:
                reader = {"bronze": self.dlm.read_bronze, "silver": self.dlm.read_silver, "gold": self.dlm.read_gold}
                df = reader[layer](table)
                passed = check_fn(df)
                results.append(QualityResult(table, layer, check_name, passed))
            except Exception as exc:
                results.append(QualityResult(table, layer, check_name, False, str(exc)))

        passed = sum(1 for r in results if r.passed)
        logger.info("Quality checks: %d / %d passed", passed, len(results))
        return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    for r in DataQualityChecker().run():
        status = "PASS" if r.passed else "FAIL"
        print(f"[{status}] [{r.layer}] {r.table}.{r.check}  {r.detail}")

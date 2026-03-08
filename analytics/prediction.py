"""
GameSight Analytics – Popularity Prediction Module
====================================================
Trains ML models (Random Forest, XGBoost) on historical
metrics to predict which games will trend next.

Features:
  - viewer_count, stream_count, reddit_mentions,
    youtube_views, steam_player_count, sentiment_score

Target:
  - trending_score (regression) or is_trending (binary)
"""

import logging
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, r2_score
import xgboost as xgb

from pyspark.sql import functions as F

from storage.delta_lake import DeltaLakeManager
from processing.spark_session import get_spark_session

logger = logging.getLogger("gamesight.analytics.prediction")

MODEL_VERSION = "v1.0"

FEATURE_COLS = [
    "total_viewers",
    "stream_count",
    "reddit_mentions",
    "steam_player_count",
    "youtube_avg_engagement",
]


class PopularityPredictor:
    """Train and run popularity prediction models."""

    def __init__(self):
        self.spark = get_spark_session("GameSight-Prediction")
        self.dlm = DeltaLakeManager(self.spark)
        self.rf_model = None
        self.xgb_model = None

    # ── Feature engineering ──────────────────────────────────────

    def _prepare_features(self) -> pd.DataFrame:
        """Load Gold trending data and convert to a Pandas DF for sklearn."""
        trending = (
            self.dlm.read_gold("trending_games")
            .fillna(0)
            .toPandas()
        )

        # Ensure numeric
        for col in FEATURE_COLS:
            if col in trending.columns:
                trending[col] = pd.to_numeric(trending[col], errors="coerce").fillna(0)

        trending["trending_score"] = pd.to_numeric(trending["trending_score"], errors="coerce").fillna(0)
        return trending

    # ── Training ─────────────────────────────────────────────────

    def train(self) -> dict:
        """Train RF and XGBoost regressors; return metrics."""
        df = self._prepare_features()

        available_features = [c for c in FEATURE_COLS if c in df.columns]
        if not available_features:
            logger.error("No feature columns available for training")
            return {}

        X = df[available_features].values
        y = df["trending_score"].values

        if len(X) < 5:
            logger.warning("Not enough data to train (%d rows)", len(X))
            return {}

        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42,
        )

        # Random Forest
        self.rf_model = RandomForestRegressor(
            n_estimators=100, max_depth=10, random_state=42,
        )
        self.rf_model.fit(X_train, y_train)
        rf_pred = self.rf_model.predict(X_test)

        # XGBoost
        self.xgb_model = xgb.XGBRegressor(
            n_estimators=200, max_depth=6, learning_rate=0.1, random_state=42,
        )
        self.xgb_model.fit(X_train, y_train)
        xgb_pred = self.xgb_model.predict(X_test)

        metrics = {
            "random_forest": {
                "mae": round(mean_absolute_error(y_test, rf_pred), 4),
                "r2": round(r2_score(y_test, rf_pred), 4),
            },
            "xgboost": {
                "mae": round(mean_absolute_error(y_test, xgb_pred), 4),
                "r2": round(r2_score(y_test, xgb_pred), 4),
            },
            "feature_importance_rf": dict(
                zip(available_features, self.rf_model.feature_importances_.tolist())
            ),
        }

        logger.info("Model training complete: %s", metrics)
        return metrics

    # ── Prediction ───────────────────────────────────────────────

    def predict(self) -> None:
        """Generate predictions for all games and save to Gold."""
        if self.rf_model is None or self.xgb_model is None:
            logger.info("Models not trained – running train first")
            self.train()

        df = self._prepare_features()
        available_features = [c for c in FEATURE_COLS if c in df.columns]

        X = df[available_features].values
        rf_scores = self.rf_model.predict(X)
        xgb_scores = self.xgb_model.predict(X)

        # Ensemble average
        ensemble = (rf_scores + xgb_scores) / 2

        predictions = pd.DataFrame({
            "game_name": df["game_name"],
            "predicted_score_rf": rf_scores,
            "predicted_score_xgb": xgb_scores,
            "predicted_score": ensemble,
            "confidence": np.clip(ensemble / (ensemble.max() + 1e-6), 0, 1),
            "model_version": MODEL_VERSION,
            "predicted_at": datetime.now(timezone.utc).isoformat(),
        })

        spark_df = self.spark.createDataFrame(predictions)
        self.dlm.write_gold(spark_df, "popularity_predictions")
        logger.info("Popularity predictions saved to Gold (%d rows)", len(predictions))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    predictor = PopularityPredictor()
    metrics = predictor.train()
    print(metrics)
    predictor.predict()

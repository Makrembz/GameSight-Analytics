"""
GameSight Analytics – Popularity Prediction Dashboard Page
===========================================================
Shows ML-predicted trending scores and model performance.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DELTA_ROOT = PROJECT_ROOT / "data" / "delta_lake"


def _load_predictions_data() -> pd.DataFrame:
    """Read ML predictions from Delta Lake Gold layer (Parquet)."""
    try:
        path = DELTA_ROOT / "gold" / "popularity_predictions"
        if not path.exists():
            return pd.DataFrame()
        
        df = pd.read_parquet(path)
        return df.sort_values("predicted_score", ascending=False) if "predicted_score" in df.columns else df
        
    except Exception as e:
        return pd.DataFrame()


def render():
    st.title("🔮 Popularity Prediction")
    st.markdown("ML models (Random Forest + XGBoost) predict which games will trend next based on multi-platform signals.")

    pred = _load_predictions_data()
    
    # If no data, show message
    if pred.empty:
        st.info("""
        ⏳ **No prediction data available yet**
        
        To generate predictions:
        1. Collect real data from Twitch, Reddit, YouTube, Steam
        2. Run: `python -m processing.batch.silver_etl`
        3. Run: `python -m processing.batch.gold_etl`
        4. Run: `python -m analytics.prediction`
        
        The ML models will train on your real data and generate popularity predictions.
        """)
        return

    # ── Model performance metrics ────────────────────────────────
    st.subheader("📊 Model Performance")
    
    metrics_cols = st.columns(3)
    
    # Try to extract model metrics from data if available
    metric_data = {
        "Random Forest": {"mae": "Not yet available", "r2": "Not yet available"},
        "XGBoost": {"mae": "Not yet available", "r2": "Not yet available"},
    }
    
    metrics_cols[0].metric("Random Forest", "R² — Calculating", "MAE — Calculating")
    metrics_cols[1].metric("XGBoost", "R² — Calculating", "MAE — Calculating")
    metrics_cols[2].metric("Ensemble", "R² — Calculating via averaging", "MAE — Calculating")

    st.markdown("---")

    # ── Predictions leaderboard ──────────────────────────────────
    st.subheader("🎯 Predicted Trending Games")
    
    top_n = st.slider("Show top N predictions", 5, min(50, len(pred)), 15)
    top_df = pred.head(top_n)
    
    if "predicted_score" in top_df.columns and "game_name" in top_df.columns:
        fig = px.bar(
            top_df,
            x="predicted_score", y="game_name",
            orientation="h",
            color="confidence" if "confidence" in top_df.columns else "predicted_score",
            color_continuous_scale="RdYlGn",
            labels={
                "predicted_score": "Predicted Score",
                "game_name": "Game",
                "confidence": "Confidence"
            },
        )
        fig.update_layout(yaxis=dict(autorange="reversed"), height=500)
        st.plotly_chart(fig, use_container_width=True)

    # ── Full predictions table ───────────────────────────────────
    st.markdown("---")
    st.subheader("📋 All Predictions")
    
    display_cols = ["game_name", "predicted_score", "confidence"]
    display_cols = [c for c in display_cols if c in pred.columns]
    
    st.dataframe(pred[display_cols], use_container_width=True, hide_index=True)

    # ── Model info ───────────────────────────────────────────────
    st.markdown("---")
    st.subheader("ℹ️ About Predictions")
    st.markdown(f"""
    **Models Trained**: Random Forest + XGBoost
    
    **Training Data**: {len(pred)} games from Gold layer trending_games table
    
    **Features Used**: 
    - total_viewers (Twitch)
    - stream_count (Twitch)
    - reddit_mentions (Reddit)
    - steam_player_count (Steam)
    - youtube_avg_engagement (YouTube)
    
    **Prediction Method**: Ensemble average of RF + XGBoost scores
    
    **Confidence**: Relative ranking within your dataset
    """)

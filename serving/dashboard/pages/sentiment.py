"""
GameSight Analytics – Sentiment Analysis Dashboard Page
========================================================
Shows community sentiment trends across Reddit, YouTube,
and Steam reviews with drill-down per game.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import numpy as np
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DELTA_ROOT = PROJECT_ROOT / "data" / "delta_lake"


def _load_sentiment_data() -> pd.DataFrame:
    """Read sentiment data from Delta Lake Gold layer (Parquet). Return empty if no data."""
    try:
        path = DELTA_ROOT / "gold" / "sentiment_summary"
        if not path.exists():
            return pd.DataFrame()
        
        df = pd.read_parquet(path)
        return df
        
    except Exception as e:
        return pd.DataFrame()


def _load_demo_timeline() -> pd.DataFrame:
    """Demo timeline data (not used, but keeping for now)."""
    from datetime import datetime, timedelta
    return pd.DataFrame()


def render():
    st.title("💬 Sentiment Analysis")
    st.markdown("Community sentiment from Reddit, YouTube, and Steam reviews powered by VADER & TextBlob NLP.")

    df = _load_sentiment_data()
    
    # If no data, show message
    if df.empty:
        st.info("""
        ⏳ **No sentiment data available yet**
        
        To analyze sentiment, you need to:
        1. Collect comment data from Reddit, YouTube, or Steam
        2. Run: `python -m analytics.sentiment`
        
        Once comments are collected, this page will show real sentiment analysis.
        """)
        return

    # Get unique sources from actual data
    available_sources = sorted(df["source"].unique().tolist()) if "source" in df.columns else []

    # ── Filters ──────────────────────────────────────────────────
    st.markdown("---")
    col_f1, col_f2 = st.columns(2)
    with col_f1:
        game_list = ["All"] + sorted(df["game_name"].unique().tolist()) if "game_name" in df.columns else ["All"]
        selected_game = st.selectbox("Select Game", game_list)
    with col_f2:
        selected_source = st.multiselect("Filter Platforms", available_sources, default=available_sources)

    filtered = df[df["source"].isin(selected_source)] if selected_source else pd.DataFrame()
    if selected_game != "All" and "game_name" in filtered.columns:
        filtered = filtered[filtered["game_name"] == selected_game]

    if filtered.empty:
        st.warning("No data for selected filters. Try different platform selection.")
        return

    # ── KPIs ─────────────────────────────────────────────────────
    cols = st.columns(4)
    pos_col = "positive_pct" if "positive_pct" in filtered.columns else None
    neu_col = "neutral_pct" if "neutral_pct" in filtered.columns else None
    neg_col = "negative_pct" if "negative_pct" in filtered.columns else None
    com_col = "total_comments" if "total_comments" in filtered.columns else None
    
    cols[0].metric("😊 Avg Positive", f"{filtered[pos_col].mean():.1f}%" if pos_col else "N/A")
    cols[1].metric("😐 Avg Neutral", f"{filtered[neu_col].mean():.1f}%" if neu_col else "N/A")
    cols[2].metric("😠 Avg Negative", f"{filtered[neg_col].mean():.1f}%" if neg_col else "N/A")
    cols[3].metric("💬 Total Comments", f"{filtered[com_col].sum():,}" if com_col else "0")

    st.markdown("---")

    # ── Summary table ────────────────────────────────────────────
    st.subheader("📊 Sentiment Summary by Source")
    st.dataframe(filtered, use_container_width=True, hide_index=True)

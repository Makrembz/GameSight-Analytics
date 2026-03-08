"""
GameSight Analytics – Trending Games Dashboard Page
=====================================================
Displays the trending games leaderboard, composite scores,
and viewer / player trends over time.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DELTA_ROOT = PROJECT_ROOT / "data" / "delta_lake"


def _load_trending_data() -> pd.DataFrame:
    """Read trending games from Delta Lake Gold layer (Parquet)."""
    try:
        path = DELTA_ROOT / "gold" / "trending_games"
        if not path.exists():
            return pd.DataFrame()
        
        df = pd.read_parquet(path)
        return df.sort_values("trending_score", ascending=False) if "trending_score" in df.columns else df
        
    except Exception as e:
        return pd.DataFrame()


def render():
    st.title("🔥 Trending Games")
    st.markdown("Real-time composite trending score combining Twitch viewers, Reddit mentions, YouTube engagement, and Steam player counts.")

    df = _load_trending_data()
    
    # If no data, show message
    if df.empty:
        st.info("""
        ⏳ **No trending data available yet**
        
        To see trending games:
        1. Collect data from Twitch, Reddit, YouTube, or Steam
        2. Run: `python -m processing.batch.silver_etl`
        3. Run: `python -m processing.batch.gold_etl`
        
        Once data is collected and ETL runs, you'll see trending games ranked by composite score.
        """)
        return

    # ── Top KPI ──────────────────────────────────────────────────
    if len(df) > 0:
        top = df.iloc[0]
        cols = st.columns(4)
        cols[0].metric("🥇 #1 Trending", top.get("game_name", "N/A"))
        cols[1].metric("Score", f"{top.get('trending_score', 0):,.1f}")
        cols[2].metric("Total Viewers", f"{top.get('total_viewers', 0):,}")
        cols[3].metric("Streams", f"{top.get('stream_count', 0):,}")

    st.markdown("---")

    # ── Leaderboard ──────────────────────────────────────────────
    st.subheader("📋 Trending Leaderboard")
    
    top_n = st.slider("Show top N games", 5, min(50, len(df)), 15)
    top_df = df.head(top_n)
    
    if "trending_score" in top_df.columns:
        fig = px.bar(
            top_df,
            x="trending_score", y="game_name",
            orientation="h",
            color="trending_score",
            color_continuous_scale="Viridis",
            labels={"trending_score": "Trending Score", "game_name": "Game"},
        )
        fig.update_layout(yaxis=dict(autorange="reversed"), height=500)
        st.plotly_chart(fig, use_container_width=True)
    
    # ── Full table ───────────────────────────────────────────────
    st.markdown("---")
    st.subheader("📊 Full Rankings")
    display_cols = ["game_name", "trending_score", "total_viewers", "stream_count"]
    display_cols = [c for c in display_cols if c in df.columns]
    
    st.dataframe(df[display_cols], use_container_width=True, hide_index=True)

    # ── Formula explanation ──────────────────────────────────────
    st.markdown("---")
    with st.expander("ℹ️ How the Trending Score works"):
        st.latex(r"""
        \text{TrendingScore} =
            0.35 \times \text{viewer\_growth}
          + 0.25 \times \text{reddit\_mentions}
          + 0.20 \times \text{youtube\_engagement}
          + 0.20 \times \text{steam\_player\_growth}
        """)

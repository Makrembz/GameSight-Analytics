"""
GameSight Analytics – Influencer Tracker Dashboard Page
========================================================
Shows streamer influence rankings and their correlation
with game popularity.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DELTA_ROOT = PROJECT_ROOT / "data" / "delta_lake"


def _load_influencer_data() -> pd.DataFrame:
    """Read influencer impact rankings from Delta Lake Gold layer (Parquet)."""
    try:
        path = DELTA_ROOT / "gold" / "influencer_impact"
        if not path.exists():
            return pd.DataFrame()
        
        df = pd.read_parquet(path)
        return df.sort_values("impact_score", ascending=False) if "impact_score" in df.columns else df
        
    except Exception as e:
        return pd.DataFrame()


def render():
    st.title("📡 Influencer Tracker")
    st.markdown("Real-time ranking of the most influential streamers and their impact on game popularity.")

    df = _load_influencer_data()
    
    # If no data, show message
    if df.empty:
        st.info("""
        ⏳ **No influencer data available yet**
        
        To see influencer rankings:
        1. Collect Twitch stream data
        2. Run: `python -m processing.batch.silver_etl`
        3. Run: `python -m processing.batch.gold_etl`
        
        Once data is collected, you'll see top streamers ranked by audience impact.
        """)
        return

    # ── Top 3 ────────────────────────────────────────────────────
    cols = st.columns(3)
    for i in range(min(3, len(df))):
        row = df.iloc[i]
        col = cols[i]
        medals = ['🥇', '🥈', '🥉']
        name = row.get("user_name", f"Streamer {i+1}")
        impact = row.get("impact_score", 0)
        viewers = row.get("total_viewers", 0)
        col.metric(
            f"{medals[i]} {name}",
            f"Impact: {impact:,.0f}",
            f"Total viewers: {viewers:,}" if viewers > 0 else "N/A"
        )

    st.markdown("---")

    # ── Leaderboard ──────────────────────────────────────────────
    st.subheader("🏆 Influencer Leaderboard")
    
    top_n = st.slider("Show top N influencers", 5, min(100, len(df)), 20)
    top_df = df.head(top_n)
    
    if "impact_score" in top_df.columns and "user_name" in top_df.columns:
        fig = px.bar(
            top_df, 
            x="impact_score", 
            y="user_name",
            orientation="h", 
            color="impact_score",
            color_continuous_scale="Plasma",
            labels={"impact_score": "Impact Score", "user_name": "Streamer"},
        )
        fig.update_layout(yaxis=dict(autorange="reversed"), height=600)
        st.plotly_chart(fig, use_container_width=True)

    # ── Statistics ───────────────────────────────────────────────
    st.markdown("---")
    st.subheader("📊 Influencer Statistics")
    
    stat_cols = st.columns(4)
    stat_cols[0].metric("Total Influencers", len(df))
    stat_cols[1].metric("Total Viewers", f"{df.get('total_viewers', pd.Series(0)).sum():,}" if "total_viewers" in df.columns else "N/A")
    stat_cols[2].metric("Avg Impact Score", f"{df.get('impact_score', pd.Series(0)).mean():,.0f}" if "impact_score" in df.columns else "N/A")
    stat_cols[3].metric("Avg Streams/Influencer", f"{df.get('stream_sessions', pd.Series(0)).mean():.0f}" if "stream_sessions" in df.columns else "N/A")

    # ── Full data table ──────────────────────────────────────────
    st.markdown("---")
    st.subheader("📋 Complete Influencer Data")
    
    display_cols = ["user_name", "impact_score", "total_viewers", "avg_viewer_count", "games_streamed_count", "stream_sessions"]
    display_cols = [c for c in display_cols if c in df.columns]
    
    st.dataframe(df[display_cols], use_container_width=True, hide_index=True)

    # ── Formula ──────────────────────────────────────────────────
    st.markdown("---")
    with st.expander("ℹ️ How Impact Score is computed"):
        st.latex(r"""
        \text{impact\_score} = 0.5 \times \text{total\_viewers}
          + 0.3 \times \text{avg\_viewers}
          + 0.2 \times \text{games\_streamed} \times 100
        """)

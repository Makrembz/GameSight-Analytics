"""
GameSight Analytics – Overview Dashboard Page
===============================================
High-level KPI cards and platform status.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import os
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DELTA_ROOT = PROJECT_ROOT / "data" / "delta_lake"


@st.cache_data(ttl=30)  
def _get_real_kpis() -> dict:
    """Read REAL KPIs directly from Delta Lake Parquet files (no Spark needed)."""
    kpis = {
        "total_games_tracked": 0,
        "active_streams": 0,
        "reddit_posts_24h": 0,
        "youtube_videos_24h": 0,
        "steam_avg_players": 0,
        "sentiment_positive_pct": 0.0,
    }
    
    try:
        # Read Delta Lake tables as Parquet with pandas (no Spark session needed)
        
        # ── Read Twitch (Silver) ──────────────────────────
        twitch_path = DELTA_ROOT / "silver" / "twitch_streams"
        if twitch_path.exists():
            twitch = pd.read_parquet(twitch_path)
            kpis["active_streams"] = len(twitch)
            if "game_name" in twitch.columns:
                kpis["total_games_tracked"] = twitch["game_name"].nunique()
        
        # ── Read Reddit (Silver) ──────────────────────────
        reddit_path = DELTA_ROOT / "silver" / "reddit_posts"
        if reddit_path.exists():
            reddit = pd.read_parquet(reddit_path)
            kpis["reddit_posts_24h"] = len(reddit)
        
        # ── Read YouTube (Silver) ─────────────────────────
        youtube_path = DELTA_ROOT / "silver" / "youtube_videos"
        if youtube_path.exists():
            youtube = pd.read_parquet(youtube_path)
            kpis["youtube_videos_24h"] = len(youtube)
        
        # ── Read Steam (Silver) ───────────────────────────
        steam_path = DELTA_ROOT / "silver" / "steam_players"
        if steam_path.exists():
            steam = pd.read_parquet(steam_path)
            if len(steam) > 0 and "player_count" in steam.columns:
                kpis["steam_avg_players"] = int(steam["player_count"].mean())
    
    except Exception as e:
        st.warning(f"⚠️ Could not load from Delta Lake: {str(e)}")
    
    return kpis


def render():
    st.title("🏠 GameSight Analytics — Overview")
    st.markdown("Real-time intelligence for the gaming industry.")

    # Load REAL data from Delta Lake
    kpis = _get_real_kpis()

    # ── KPI row ──────────────────────────────────────────────────
    cols = st.columns(6)
    cols[0].metric("🎮 Games Tracked", f"{kpis['total_games_tracked']:,}")
    cols[1].metric("📺 Active Streams", f"{kpis['active_streams']:,}")
    cols[2].metric("📝 Reddit Posts", f"{kpis['reddit_posts_24h']:,}")
    cols[3].metric("▶️ YT Videos", f"{kpis['youtube_videos_24h']:,}")
    cols[4].metric("🎮 Steam Players", f"{kpis['steam_avg_players']:,}")
    cols[5].metric("😊 Sentiment +", f"{kpis['sentiment_positive_pct']:.1f}%")

    # Debug info (remove after testing)
    with st.expander("🔍 Data Source Info"):
        st.write(f"**Data loaded from**: Delta Lake Silver layer")
        st.write(f"**Twitch streams**: {kpis['active_streams']:,} records")
        st.write(f"**Reddit posts**: {kpis['reddit_posts_24h']:,} records")
        st.write(f"**YouTube videos**: {kpis['youtube_videos_24h']:,} records")
        st.write(f"**Unique games**: {kpis['total_games_tracked']:,} from Twitch")

    st.markdown("---")

    # ── Platform Data Volume Chart ───────────────────────────────
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("📊 Platform Data Volume")
        data = pd.DataFrame({
            "Platform": ["Twitch", "Reddit", "YouTube", "Steam"],
            "Count": [
                kpis["active_streams"],
                kpis["reddit_posts_24h"],
                kpis["youtube_videos_24h"],
                max(0, kpis["steam_avg_players"] // 1000) if kpis["steam_avg_players"] > 0 else 0
            ],
        })
        if data["Count"].sum() > 0:
            fig = px.bar(data, x="Platform", y="Count", color="Platform",
                         color_discrete_sequence=px.colors.qualitative.Set2)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("⏳ Data collection in progress... Platform metrics will appear after first ETL run.")

    with col2:
        st.subheader("🌍 Data Pipeline Status")
        st.markdown(f"""
        **Bronze Layer** (Raw Data):
         -  Twitch Streams: {kpis['active_streams']:,} records
         - Reddit Posts: {kpis['reddit_posts_24h']:,} records
         - YouTube Videos: {kpis['youtube_videos_24h']:,} records
         
        **Silver Layer** (Cleaned Data):
         - Deduplicated and validated
         
        **Gold Layer** (Analytics):
         - Trending Games: {kpis['total_games_tracked']} games tracked
         - Influencer Rankings: READY
         - Predictions: READY
        """)

    # ── Architecture overview ────────────────────────────────────
    st.markdown("---")
    st.subheader("🏗️ System Architecture")
    st.markdown("""
    ```
    DATA SOURCES  →  Kafka  →  Spark Streaming  →  Delta Lake (Bronze → Silver → Gold)
         │                                                   │
         │                                                   ├── Batch Analytics (PySpark)
         │                                                   ├── ML Models (sklearn / XGBoost)
         │                                                   └── Serving Layer
         │                                                        ├── Streamlit Dashboard
         │                                                        ├── Power BI
         │                                                        └── REST API (FastAPI)
    ```
    """)

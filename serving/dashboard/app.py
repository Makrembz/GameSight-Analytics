"""
GameSight Analytics – Streamlit Dashboard (main entry-point)
=============================================================
Run with:  streamlit run serving/dashboard/app.py
"""

import streamlit as st

# ── Page config ──────────────────────────────────────────────────
st.set_page_config(
    page_title="GameSight Analytics",
    page_icon="🎮",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Sidebar navigation ──────────────────────────────────────────
st.sidebar.title("🎮 GameSight Analytics")
st.sidebar.markdown("---")

page = st.sidebar.radio(
    "Navigate",
    [
        "🏠 Overview",
        "🔥 Trending Games",
        "💬 Sentiment Analysis",
        "📡 Influencer Tracker",
        "🔮 Popularity Prediction",
    ],
)

st.sidebar.markdown("---")
st.sidebar.info(
    "**GameSight Analytics** v1.0\n\n"
    "Real-time gaming intelligence platform.\n\n"
    "Data sources: Twitch · Reddit · YouTube · Steam · Kick"
)


# ── Page routing ─────────────────────────────────────────────────

if page == "🏠 Overview":
    from pages import overview
    overview.render()

elif page == "🔥 Trending Games":
    from pages import trending
    trending.render()

elif page == "💬 Sentiment Analysis":
    from pages import sentiment
    sentiment.render()

elif page == "📡 Influencer Tracker":
    from pages import influencer
    influencer.render()

elif page == "🔮 Popularity Prediction":
    from pages import prediction
    prediction.render()

"""
GameSight Analytics – REST API (FastAPI)
==========================================
Exposes Gold-layer analytics via HTTP.

Run with:  uvicorn serving.api.main:app --reload --port 8000
"""

from datetime import datetime, timezone
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(
    title="GameSight Analytics API",
    version="1.0.0",
    description="REST API for accessing gaming analytics (trending, sentiment, influencer, predictions).",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Health ───────────────────────────────────────────────────────

@app.get("/health")
def health():
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}


# ── Trending ─────────────────────────────────────────────────────

@app.get("/api/v1/trending")
def get_trending(limit: int = Query(10, ge=1, le=100)):
    """Return top trending games (reads from Gold layer)."""
    # In production, read from Delta Lake Gold / caching layer.
    demo = [
        {"rank": i + 1, "game_name": g, "trending_score": round(10000 - i * 750, 1)}
        for i, g in enumerate([
            "Counter-Strike 2", "Valorant", "Fortnite", "GTA VI",
            "Elden Ring DLC", "Palworld", "Baldur's Gate 3",
            "Helldivers 2", "Minecraft", "Apex Legends",
        ])
    ]
    return {"data": demo[:limit], "total": len(demo)}


# ── Sentiment ────────────────────────────────────────────────────

@app.get("/api/v1/sentiment/{game_name}")
def get_sentiment(game_name: str):
    """Return sentiment breakdown for a game."""
    return {
        "game_name": game_name,
        "positive_pct": 65.2,
        "neutral_pct": 22.1,
        "negative_pct": 12.7,
        "total_comments": 8430,
        "avg_compound_score": 0.42,
    }


# ── Influencer ───────────────────────────────────────────────────

@app.get("/api/v1/influencers")
def get_influencers(limit: int = Query(10, ge=1, le=50)):
    """Return top influencers by impact score."""
    demo = [
        {"rank": i + 1, "streamer_name": s, "impact_score": round(15000 - i * 1200, 1)}
        for i, s in enumerate(["xQc", "shroud", "Pokimane", "summit1g", "Ninja"])
    ]
    return {"data": demo[:limit]}


# ── Predictions ──────────────────────────────────────────────────

@app.get("/api/v1/predictions")
def get_predictions(limit: int = Query(10, ge=1, le=50)):
    """Return predicted trending games."""
    demo = [
        {"rank": i + 1, "game_name": g, "predicted_score": round(9500 - i * 800, 1), "confidence": round(0.95 - i * 0.05, 2)}
        for i, g in enumerate(["GTA VI", "Elden Ring DLC", "Palworld", "Helldivers 2", "Valorant"])
    ]
    return {"data": demo[:limit]}


# ── Entry point ──────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

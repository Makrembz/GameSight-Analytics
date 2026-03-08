"""
GameSight Analytics – Steam Kafka Producer
============================================
Polls the Steam Web API for:
  • Most-played games
  • Current player counts
  • App details (genres, tags)
  • User reviews
and publishes events to Kafka.
"""

import logging
import time
from datetime import datetime, timezone

import requests

from config.settings import SteamConfig, KafkaConfig
from ingestion.kafka_setup import get_producer

logger = logging.getLogger("gamesight.ingestion.steam")

# Popular Steam App IDs for initial tracking
DEFAULT_APP_IDS: list[int] = [
    730,      # CS2
    570,      # Dota 2
    440,      # Team Fortress 2
    578080,   # PUBG
    1172470,  # Apex Legends
    252490,   # Rust
    271590,   # GTA V
    1091500,  # Cyberpunk 2077
    892970,   # Valheim
    1245620,  # Elden Ring
    1174180,  # Red Dead Redemption 2
    413150,   # Stardew Valley
    105600,   # Terraria
    1599340,  # Lost Ark
    2357570,  # Overwatch 2
]


class SteamProducer:
    """Fetches Steam data and produces Kafka messages."""

    def __init__(self):
        self.producer = get_producer()
        self.session = requests.Session()
        logger.info("Steam producer initialised")

    # ----- data fetching -----
    def fetch_player_count(self, app_id: int) -> dict | None:
        """Return current player count for a Steam app."""
        try:
            resp = self.session.get(
                SteamConfig.PLAYER_COUNT_URL,
                params={"appid": app_id, "key": SteamConfig.API_KEY},
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json().get("response", {})
            return {
                "app_id": app_id,
                "player_count": data.get("player_count", 0),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "steam",
            }
        except Exception:
            logger.warning("Failed to fetch player count for app %d", app_id)
            return None

    def fetch_app_details(self, app_id: int) -> dict | None:
        """Return store details (name, genres, tags) for a Steam app."""
        try:
            resp = self.session.get(
                SteamConfig.APP_DETAILS_URL,
                params={"appids": app_id},
                timeout=10,
            )
            resp.raise_for_status()
            payload = resp.json().get(str(app_id), {})
            if not payload.get("success"):
                return None
            data = payload["data"]
            return {
                "app_id": app_id,
                "name": data.get("name", ""),
                "type": data.get("type", ""),
                "is_free": data.get("is_free", False),
                "short_description": data.get("short_description", "")[:500],
                "genres": [g["description"] for g in data.get("genres", [])],
                "categories": [c["description"] for c in data.get("categories", [])],
                "release_date": data.get("release_date", {}).get("date", ""),
                "developers": data.get("developers", []),
                "publishers": data.get("publishers", []),
                "metacritic_score": data.get("metacritic", {}).get("score"),
                "recommendations": data.get("recommendations", {}).get("total", 0),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "steam",
            }
        except Exception:
            logger.warning("Failed to fetch details for app %d", app_id)
            return None

    def fetch_reviews(self, app_id: int, num_per_page: int = 20) -> list[dict]:
        """Fetch recent user reviews for a Steam app."""
        url = f"https://store.steampowered.com/appreviews/{app_id}"
        try:
            resp = self.session.get(
                url,
                params={
                    "json": 1,
                    "filter": "recent",
                    "language": "english",
                    "num_per_page": num_per_page,
                    "purchase_type": "all",
                },
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json()
        except Exception:
            logger.warning("Failed to fetch reviews for app %d", app_id)
            return []

        reviews: list[dict] = []
        for r in data.get("reviews", []):
            reviews.append({
                "review_id": r.get("recommendationid", ""),
                "app_id": app_id,
                "author_steamid": r.get("author", {}).get("steamid", ""),
                "voted_up": r.get("voted_up", False),
                "review_text": r.get("review", "")[:2000],
                "votes_up": r.get("votes_up", 0),
                "votes_funny": r.get("votes_funny", 0),
                "playtime_at_review": r.get("author", {}).get("playtime_at_review", 0),
                "timestamp_created": r.get("timestamp_created", 0),
                "language": r.get("language", "english"),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "steam",
            })
        return reviews

    # ----- publishing -----
    def publish_player_counts(self, records: list[dict]) -> None:
        for rec in records:
            self.producer.send(
                KafkaConfig.TOPIC_STEAM_PLAYERS,
                key=str(rec["app_id"]),
                value=rec,
            )
        self.producer.flush()
        logger.info("Published %d Steam player counts", len(records))

    def publish_reviews(self, reviews: list[dict]) -> None:
        for rev in reviews:
            self.producer.send(
                KafkaConfig.TOPIC_STEAM_REVIEWS,
                key=rev["review_id"],
                value=rev,
            )
        self.producer.flush()
        logger.info("Published %d Steam reviews", len(reviews))

    # ----- main loop -----
    def run(self, app_ids: list[int] | None = None) -> None:
        app_ids = app_ids or DEFAULT_APP_IDS
        logger.info(
            "Steam producer started (apps=%d, interval=%ds)",
            len(app_ids),
            SteamConfig.POLL_INTERVAL_SEC,
        )

        while True:
            player_records: list[dict] = []
            for app_id in app_ids:
                try:
                    rec = self.fetch_player_count(app_id)
                    if rec:
                        # Enrich with name from details
                        details = self.fetch_app_details(app_id)
                        if details:
                            rec["game_name"] = details["name"]
                            rec["genres"] = details.get("genres", [])
                        player_records.append(rec)

                    reviews = self.fetch_reviews(app_id)
                    self.publish_reviews(reviews)
                except Exception:
                    logger.exception("Error processing app %d", app_id)

                time.sleep(1)  # rate-limit Steam API calls

            self.publish_player_counts(player_records)
            time.sleep(SteamConfig.POLL_INTERVAL_SEC)

    def close(self) -> None:
        self.producer.close()
        self.session.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    prod = SteamProducer()
    try:
        prod.run()
    except KeyboardInterrupt:
        prod.close()

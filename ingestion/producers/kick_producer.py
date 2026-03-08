"""
GameSight Analytics – Kick Kafka Producer
===========================================
Scrapes the unofficial Kick API for live-stream data
and publishes events to Kafka.

Note: Kick does not offer an official public API.  We use
documented community endpoints that may change without notice.
"""

import logging
import time
from datetime import datetime, timezone

import requests

from config.settings import KafkaConfig
from ingestion.kafka_setup import get_producer

logger = logging.getLogger("gamesight.ingestion.kick")

KICK_API_BASE = "https://kick.com/api/v2"
POLL_INTERVAL_SEC = 120


class KickProducer:
    """Fetches Kick streaming data and produces Kafka messages."""

    def __init__(self):
        self.producer = get_producer()
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "GameSightAnalytics/1.0",
            "Accept": "application/json",
        })
        logger.info("Kick producer initialised")

    # ----- data fetching -----
    def fetch_live_streams(self, category_slug: str = "games") -> list[dict]:
        """Fetch currently live streams in a category."""
        url = f"{KICK_API_BASE}/categories/{category_slug}/livestreams"
        try:
            resp = self.session.get(url, timeout=10)
            resp.raise_for_status()
            data = resp.json()
        except Exception:
            logger.warning("Failed to fetch Kick streams for %s", category_slug)
            return []

        streams: list[dict] = []
        items = data if isinstance(data, list) else data.get("data", [])
        for item in items:
            streams.append({
                "stream_id": str(item.get("id", "")),
                "channel_slug": item.get("slug", ""),
                "channel_name": item.get("channel", {}).get("slug", ""),
                "title": item.get("session_title", ""),
                "viewer_count": item.get("viewer_count", 0),
                "language": item.get("language", ""),
                "category": item.get("category", {}).get("name", ""),
                "is_live": True,
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "kick",
            })
        return streams

    def fetch_channel(self, channel_slug: str) -> dict | None:
        """Fetch details for a specific channel."""
        url = f"{KICK_API_BASE}/channels/{channel_slug}"
        try:
            resp = self.session.get(url, timeout=10)
            resp.raise_for_status()
            data = resp.json()
            return {
                "channel_id": str(data.get("id", "")),
                "slug": data.get("slug", ""),
                "user_name": data.get("user", {}).get("username", ""),
                "followers_count": data.get("followers_count", 0),
                "is_live": data.get("livestream") is not None,
                "viewer_count": (data.get("livestream") or {}).get("viewer_count", 0),
                "category": (data.get("livestream") or {}).get("category", {}).get("name", ""),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "kick",
            }
        except Exception:
            logger.warning("Failed to fetch Kick channel %s", channel_slug)
            return None

    # ----- publishing -----
    def publish_streams(self, streams: list[dict]) -> None:
        for s in streams:
            self.producer.send(
                KafkaConfig.TOPIC_KICK_STREAMS,
                key=s["stream_id"],
                value=s,
            )
        self.producer.flush()
        logger.info("Published %d Kick streams", len(streams))

    # ----- main loop -----
    def run(self) -> None:
        logger.info("Kick producer started (interval=%ds)", POLL_INTERVAL_SEC)

        while True:
            try:
                streams = self.fetch_live_streams()
                self.publish_streams(streams)
            except Exception:
                logger.exception("Kick polling cycle error")

            time.sleep(POLL_INTERVAL_SEC)

    def close(self) -> None:
        self.producer.close()
        self.session.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    prod = KickProducer()
    try:
        prod.run()
    except KeyboardInterrupt:
        prod.close()

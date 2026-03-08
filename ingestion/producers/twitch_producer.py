"""
GameSight Analytics – Twitch Kafka Producer
=============================================
Polls the Twitch Helix API for:
  • Top games (by viewer count)
  • Top live streams per game
and publishes events to the corresponding Kafka topics.
"""

import logging
import time
from datetime import datetime, timezone

from twitchAPI.twitch import Twitch
from twitchAPI.type import AuthScope

from config.settings import TwitchConfig, KafkaConfig
from ingestion.kafka_setup import get_producer

logger = logging.getLogger("gamesight.ingestion.twitch")


class TwitchProducer:
    """Fetches Twitch data and produces Kafka messages."""

    def __init__(self):
        self.producer = get_producer()
        self.twitch: Twitch | None = None

    # ----- authentication -----
    async def _authenticate(self) -> None:
        self.twitch = await Twitch(
            TwitchConfig.CLIENT_ID,
            TwitchConfig.CLIENT_SECRET,
        )
        logger.info("Authenticated with Twitch API")

    # ----- data fetching -----
    async def fetch_top_games(self) -> list[dict]:
        """Return the current top games on Twitch."""
        if self.twitch is None:
            await self._authenticate()

        games: list[dict] = []
        async for game in self.twitch.get_top_games(first=TwitchConfig.TOP_GAMES_LIMIT):
            games.append({
                "game_id": game.id,
                "game_name": game.name,
                "box_art_url": game.box_art_url,
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "twitch",
            })
        return games

    async def fetch_top_streams(self, game_id: str | None = None) -> list[dict]:
        """Return the top live streams, optionally filtered by game."""
        if self.twitch is None:
            await self._authenticate()

        streams: list[dict] = []
        params = {"first": TwitchConfig.TOP_STREAMS_LIMIT}
        if game_id:
            params["game_id"] = game_id

        async for stream in self.twitch.get_streams(**params):
            streams.append({
                "stream_id": stream.id,
                "user_id": stream.user_id,
                "user_name": stream.user_name,
                "game_id": stream.game_id,
                "game_name": stream.game_name,
                "title": stream.title,
                "viewer_count": stream.viewer_count,
                "language": stream.language,
                "started_at": stream.started_at.isoformat() if stream.started_at else None,
                "tags": stream.tags or [],
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "twitch",
            })
        return streams

    # ----- publishing -----
    def publish_games(self, games: list[dict]) -> None:
        for game in games:
            self.producer.send(
                KafkaConfig.TOPIC_TWITCH_GAMES,
                key=game["game_id"],
                value=game,
            )
        self.producer.flush()
        logger.info("Published %d Twitch games", len(games))

    def publish_streams(self, streams: list[dict]) -> None:
        for stream in streams:
            self.producer.send(
                KafkaConfig.TOPIC_TWITCH_STREAMS,
                key=stream["stream_id"],
                value=stream,
            )
        self.producer.flush()
        logger.info("Published %d Twitch streams", len(streams))

    # ----- main loop -----
    async def run(self) -> None:
        """Continuously poll Twitch and publish to Kafka."""
        await self._authenticate()
        logger.info("Twitch producer started (interval=%ds)", TwitchConfig.POLL_INTERVAL_SEC)

        while True:
            try:
                games = await self.fetch_top_games()
                self.publish_games(games)

                streams = await self.fetch_top_streams()
                self.publish_streams(streams)
            except Exception:
                logger.exception("Error in Twitch polling cycle")

            time.sleep(TwitchConfig.POLL_INTERVAL_SEC)

    def close(self) -> None:
        self.producer.close()


# ----- entry-point -----
if __name__ == "__main__":
    import asyncio

    logging.basicConfig(level=logging.INFO)
    producer = TwitchProducer()
    try:
        asyncio.run(producer.run())
    except KeyboardInterrupt:
        producer.close()

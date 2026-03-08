"""
GameSight Analytics – Unit Tests: Ingestion
=============================================
"""

import json
import pytest
from unittest.mock import patch, MagicMock
from datetime import datetime


class TestKafkaSetup:
    """Tests for ingestion.kafka_setup."""

    @patch("ingestion.kafka_setup.KafkaAdminClient")
    def test_kafka_health_check_success(self, mock_admin):
        mock_admin.return_value.close.return_value = None
        from ingestion.kafka_setup import kafka_is_available
        assert kafka_is_available() is True

    @patch("ingestion.kafka_setup.KafkaAdminClient", side_effect=Exception("no broker"))
    def test_kafka_health_check_failure(self, mock_admin):
        from ingestion.kafka_setup import kafka_is_available
        assert kafka_is_available() is False


class TestSteamProducer:
    """Tests for ingestion.producers.steam_producer."""

    @patch("ingestion.producers.steam_producer.requests.Session")
    @patch("ingestion.producers.steam_producer.get_producer")
    def test_fetch_player_count(self, mock_producer, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"response": {"player_count": 12345}}
        mock_resp.raise_for_status.return_value = None
        mock_session.return_value.get.return_value = mock_resp

        from ingestion.producers.steam_producer import SteamProducer
        producer = SteamProducer()
        result = producer.fetch_player_count(730)

        assert result is not None
        assert result["app_id"] == 730
        assert result["player_count"] == 12345
        assert result["source"] == "steam"


class TestRedditProducer:
    """Tests for ingestion.producers.reddit_producer."""

    @patch("ingestion.producers.reddit_producer.praw.Reddit")
    @patch("ingestion.producers.reddit_producer.get_producer")
    def test_init(self, mock_producer, mock_reddit):
        from ingestion.producers.reddit_producer import RedditProducer
        producer = RedditProducer()
        assert producer is not None
        mock_reddit.assert_called_once()

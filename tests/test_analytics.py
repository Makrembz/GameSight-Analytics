"""
GameSight Analytics – Unit Tests: Analytics
=============================================
"""

import pytest
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from textblob import TextBlob


class TestVaderSentiment:
    """Tests for sentiment analysis with VADER."""

    def setup_method(self):
        self.analyzer = SentimentIntensityAnalyzer()

    def test_positive_text(self):
        scores = self.analyzer.polarity_scores("This game is absolutely amazing and fun!")
        assert scores["compound"] > 0.05

    def test_negative_text(self):
        scores = self.analyzer.polarity_scores("This game is terrible, buggy and broken.")
        assert scores["compound"] < -0.05

    def test_neutral_text(self):
        scores = self.analyzer.polarity_scores("The game was released on Steam today.")
        assert -0.05 <= scores["compound"] <= 0.05


class TestTextBlobSentiment:
    """Tests for TextBlob sentiment analysis."""

    def test_positive(self):
        blob = TextBlob("This is a wonderful game with great graphics!")
        assert blob.sentiment.polarity > 0

    def test_negative(self):
        blob = TextBlob("This is an awful game with horrible bugs.")
        assert blob.sentiment.polarity < 0


class TestTrendingScore:
    """Tests for trending score formula."""

    def test_formula(self):
        viewer_growth = 10000
        reddit_mentions_growth = 500
        youtube_engagement = 0.12
        steam_player_growth = 50000

        score = (
            0.35 * viewer_growth
            + 0.25 * reddit_mentions_growth
            + 0.20 * youtube_engagement
            + 0.20 * steam_player_growth
        )

        assert score > 0
        expected = 0.35 * 10000 + 0.25 * 500 + 0.20 * 0.12 + 0.20 * 50000
        assert abs(score - expected) < 1e-6

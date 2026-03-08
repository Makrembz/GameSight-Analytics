"""
GameSight Analytics – YouTube Kafka Producer
==============================================
Uses the YouTube Data API v3 to search for gaming videos and
fetch engagement metrics, then publishes to Kafka.
"""

import logging
import time
from datetime import datetime, timezone

from googleapiclient.discovery import build

from config.settings import YouTubeConfig, KafkaConfig
from ingestion.kafka_setup import get_producer

logger = logging.getLogger("gamesight.ingestion.youtube")


class YouTubeProducer:
    """Fetches YouTube gaming data and produces Kafka messages."""

    def __init__(self):
        self.producer = get_producer()
        self.youtube = build("youtube", "v3", developerKey=YouTubeConfig.API_KEY)
        logger.info("YouTube API client initialised")

    # ----- data fetching -----
    def search_videos(self, query: str, max_results: int | None = None) -> list[dict]:
        """Search for gaming videos and return metadata + stats."""
        max_results = max_results or YouTubeConfig.MAX_RESULTS

        search_resp = (
            self.youtube.search()
            .list(
                q=query,
                part="snippet",
                type="video",
                videoCategoryId="20",  # Gaming category
                order="relevance",
                maxResults=max_results,
            )
            .execute()
        )

        video_ids = [item["id"]["videoId"] for item in search_resp.get("items", [])]
        if not video_ids:
            return []

        stats_resp = (
            self.youtube.videos()
            .list(part="statistics,contentDetails", id=",".join(video_ids))
            .execute()
        )
        stats_map = {v["id"]: v for v in stats_resp.get("items", [])}

        videos: list[dict] = []
        for item in search_resp["items"]:
            vid = item["id"]["videoId"]
            snippet = item["snippet"]
            stats = stats_map.get(vid, {}).get("statistics", {})

            videos.append({
                "video_id": vid,
                "title": snippet.get("title", ""),
                "description": snippet.get("description", "")[:500],
                "channel_id": snippet.get("channelId", ""),
                "channel_title": snippet.get("channelTitle", ""),
                "published_at": snippet.get("publishedAt", ""),
                "view_count": int(stats.get("viewCount", 0)),
                "like_count": int(stats.get("likeCount", 0)),
                "comment_count": int(stats.get("commentCount", 0)),
                "search_query": query,
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "youtube",
            })
        return videos

    def fetch_comments(self, video_id: str, max_results: int = 30) -> list[dict]:
        """Fetch top-level comments for a video."""
        try:
            resp = (
                self.youtube.commentThreads()
                .list(
                    part="snippet",
                    videoId=video_id,
                    order="relevance",
                    maxResults=max_results,
                    textFormat="plainText",
                )
                .execute()
            )
        except Exception:
            logger.warning("Comments disabled or unavailable for %s", video_id)
            return []

        comments: list[dict] = []
        for item in resp.get("items", []):
            top = item["snippet"]["topLevelComment"]["snippet"]
            comments.append({
                "comment_id": item["id"],
                "video_id": video_id,
                "author": top.get("authorDisplayName", ""),
                "text": top.get("textDisplay", "")[:2000],
                "like_count": top.get("likeCount", 0),
                "published_at": top.get("publishedAt", ""),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "youtube",
            })
        return comments

    # ----- publishing -----
    def publish_videos(self, videos: list[dict]) -> None:
        for v in videos:
            self.producer.send(
                KafkaConfig.TOPIC_YOUTUBE_VIDEOS,
                key=v["video_id"],
                value=v,
            )
        self.producer.flush()
        logger.info("Published %d YouTube videos", len(videos))

    def publish_comments(self, comments: list[dict]) -> None:
        for c in comments:
            self.producer.send(
                KafkaConfig.TOPIC_YOUTUBE_COMMENTS,
                key=c["comment_id"],
                value=c,
            )
        self.producer.flush()
        logger.info("Published %d YouTube comments", len(comments))

    # ----- main loop -----
    def run(self) -> None:
        logger.info(
            "YouTube producer started (queries=%d, interval=%ds)",
            len(YouTubeConfig.SEARCH_QUERIES),
            YouTubeConfig.POLL_INTERVAL_SEC,
        )

        while True:
            for query in YouTubeConfig.SEARCH_QUERIES:
                try:
                    videos = self.search_videos(query)
                    self.publish_videos(videos)

                    for video in videos[:5]:
                        comments = self.fetch_comments(video["video_id"])
                        self.publish_comments(comments)

                except Exception:
                    logger.exception("Error searching YouTube for '%s'", query)

            time.sleep(YouTubeConfig.POLL_INTERVAL_SEC)

    def close(self) -> None:
        self.producer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    prod = YouTubeProducer()
    try:
        prod.run()
    except KeyboardInterrupt:
        prod.close()

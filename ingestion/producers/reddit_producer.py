"""
GameSight Analytics – Reddit Kafka Producer
=============================================
Uses PRAW to collect posts and comments from gaming subreddits
and publishes them to Kafka.
"""

import logging
import time
from datetime import datetime, timezone

import praw

from config.settings import RedditConfig, KafkaConfig
from ingestion.kafka_setup import get_producer

logger = logging.getLogger("gamesight.ingestion.reddit")


class RedditProducer:
    """Fetches Reddit data and produces Kafka messages."""

    def __init__(self):
        self.producer = get_producer()
        self.reddit = praw.Reddit(
            client_id=RedditConfig.CLIENT_ID,
            client_secret=RedditConfig.CLIENT_SECRET,
            user_agent=RedditConfig.USER_AGENT,
        )
        logger.info("Authenticated with Reddit API")

    # ----- data fetching -----
    def fetch_hot_posts(self, subreddit_name: str, limit: int | None = None) -> list[dict]:
        """Fetch hot posts from a subreddit."""
        limit = limit or RedditConfig.POST_LIMIT
        subreddit = self.reddit.subreddit(subreddit_name)

        posts: list[dict] = []
        for post in subreddit.hot(limit=limit):
            posts.append({
                "post_id": post.id,
                "subreddit": subreddit_name,
                "title": post.title,
                "selftext": post.selftext[:2000] if post.selftext else "",
                "score": post.score,
                "upvote_ratio": post.upvote_ratio,
                "num_comments": post.num_comments,
                "author": str(post.author) if post.author else "[deleted]",
                "created_utc": datetime.fromtimestamp(post.created_utc, tz=timezone.utc).isoformat(),
                "url": post.url,
                "permalink": f"https://reddit.com{post.permalink}",
                "is_self": post.is_self,
                "flair": post.link_flair_text,
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "reddit",
            })
        return posts

    def fetch_comments(self, post_id: str, limit: int = 20) -> list[dict]:
        """Fetch top-level comments for a post."""
        submission = self.reddit.submission(id=post_id)
        submission.comments.replace_more(limit=0)

        comments: list[dict] = []
        for comment in submission.comments[:limit]:
            comments.append({
                "comment_id": comment.id,
                "post_id": post_id,
                "subreddit": str(submission.subreddit),
                "body": comment.body[:2000],
                "score": comment.score,
                "author": str(comment.author) if comment.author else "[deleted]",
                "created_utc": datetime.fromtimestamp(comment.created_utc, tz=timezone.utc).isoformat(),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source": "reddit",
            })
        return comments

    # ----- publishing -----
    def publish_posts(self, posts: list[dict]) -> None:
        for post in posts:
            self.producer.send(
                KafkaConfig.TOPIC_REDDIT_POSTS,
                key=post["post_id"],
                value=post,
            )
        self.producer.flush()
        logger.info("Published %d Reddit posts", len(posts))

    def publish_comments(self, comments: list[dict]) -> None:
        for comment in comments:
            self.producer.send(
                KafkaConfig.TOPIC_REDDIT_COMMENTS,
                key=comment["comment_id"],
                value=comment,
            )
        self.producer.flush()
        logger.info("Published %d Reddit comments", len(comments))

    # ----- main loop -----
    def run(self) -> None:
        """Poll all configured subreddits and publish to Kafka."""
        logger.info(
            "Reddit producer started (subreddits=%d, interval=%ds)",
            len(RedditConfig.SUBREDDITS),
            RedditConfig.POLL_INTERVAL_SEC,
        )

        while True:
            for sub in RedditConfig.SUBREDDITS:
                try:
                    posts = self.fetch_hot_posts(sub)
                    self.publish_posts(posts)

                    # Fetch comments for top 5 posts
                    for post in posts[:5]:
                        comments = self.fetch_comments(post["post_id"])
                        self.publish_comments(comments)

                except Exception:
                    logger.exception("Error fetching r/%s", sub)

            time.sleep(RedditConfig.POLL_INTERVAL_SEC)

    def close(self) -> None:
        self.producer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    prod = RedditProducer()
    try:
        prod.run()
    except KeyboardInterrupt:
        prod.close()

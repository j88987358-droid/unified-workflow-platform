"""Collect public Reddit posts through the official PRAW read-only client."""
import os

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class RedditCollectorWorker(BaseWorker):
    name = "Reddit Public Post Collector"
    version = "1.0.0"

    def __init__(self):
        self.repository = None
        self.reddit = None
        self.subreddits = []

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Reddit collection")
        client_id = os.environ.get("REDDIT_CLIENT_ID")
        client_secret = os.environ.get("REDDIT_CLIENT_SECRET")
        user_agent = os.environ.get("REDDIT_USER_AGENT", "UnifiedWorkflowPlatform/1.0")
        raw_subreddits = os.environ.get("UWP_REDDIT_SUBREDDITS", "")
        self.subreddits = [name.strip() for name in raw_subreddits.split(",") if name.strip()]
        if not client_id or not client_secret:
            raise RuntimeError("REDDIT_CLIENT_ID and REDDIT_CLIENT_SECRET are required")
        if not self.subreddits:
            raise RuntimeError("UWP_REDDIT_SUBREDDITS must list approved subreddits")
        import praw
        self.reddit = praw.Reddit(
            client_id=client_id,
            client_secret=client_secret,
            user_agent=user_agent,
            check_for_async=False,
        )
        self.repository = MonitoringRepository(storage)

    def execute(self, task):
        if self.repository is None or self.reddit is None:
            raise RuntimeError("Reddit collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        limit = max(1, min(int(data.get("limit", 25)), 100))
        saved = 0
        for subreddit_name in self.subreddits:
            for post in self.reddit.subreddit(subreddit_name).new(limit=limit):
                record = {
                    "source": "reddit",
                    "source_id": str(post.id),
                    "source_group": subreddit_name,
                    "title": str(post.title),
                    "content": str(post.selftext or ""),
                    "author": str(post.author) if post.author else None,
                    "url": f"https://www.reddit.com{post.permalink}",
                    "published_at": int(post.created_utc),
                    "num_comments": int(post.num_comments),
                    "score": int(post.score),
                    "raw_payload": {
                        "is_self": bool(post.is_self),
                        "link_flair_text": post.link_flair_text,
                    },
                }
                self.repository.save_item(record)
                saved += 1
        return {"source": "reddit", "saved": saved, "subreddits": len(self.subreddits)}

    def health_check(self):
        return self.repository is not None and self.reddit is not None

    def shutdown(self):
        # PRAW owns an HTTP session; close it before dropping the client so
        # repeated runner sessions do not leave connection resources behind.
        if self.reddit is not None:
            close = getattr(self.reddit, "close", None)
            if callable(close):
                close()
        self.reddit = None

"""Collect public Reddit posts through official PRAW read-only clients.

When three credential sets are configured, subreddit lists are divided into
balanced sequential shards (for 20 names: 7 / 7 / 6). This is API credential
partitioning inside one worker, not parallel runner execution.
"""
import os

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class RedditCollectorWorker(BaseWorker):
    name = "Reddit Public Post Collector"
    version = "1.1.0"

    def __init__(self):
        self.repository = None
        self.reddit = None  # Backwards-compatible alias for the first client.
        self.reddits = []
        self.subreddits = []
        self.subreddit_clients = {}

    @staticmethod
    def _configured_credentials():
        credentials = []
        numbered_values = []
        for index in range(1, 4):
            client_id = os.environ.get(f"REDDIT_CLIENT_ID_{index}")
            client_secret = os.environ.get(f"REDDIT_CLIENT_SECRET_{index}")
            user_agent = os.environ.get(
                f"REDDIT_USER_AGENT_{index}",
                "UnifiedWorkflowPlatform/1.0",
            )
            numbered_values.append((client_id, client_secret))
            if bool(client_id) != bool(client_secret):
                raise RuntimeError(
                    f"REDDIT_CLIENT_ID_{index} and REDDIT_CLIENT_SECRET_{index} must be configured together"
                )
            if client_id and client_secret:
                credentials.append((client_id, client_secret, user_agent))

        if credentials:
            if len(credentials) != 3:
                raise RuntimeError(
                    "Configure all three numbered Reddit credential sets or use the legacy single credential set"
                )
            return credentials

        client_id = os.environ.get("REDDIT_CLIENT_ID")
        client_secret = os.environ.get("REDDIT_CLIENT_SECRET")
        if not client_id or not client_secret:
            raise RuntimeError(
                "Three numbered Reddit credential sets or REDDIT_CLIENT_ID/REDDIT_CLIENT_SECRET are required"
            )
        return [(
            client_id,
            client_secret,
            os.environ.get("REDDIT_USER_AGENT", "UnifiedWorkflowPlatform/1.0"),
        )]

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Reddit collection")
        raw_subreddits = os.environ.get("UWP_REDDIT_SUBREDDITS", "")
        self.subreddits = [
            name.strip().removeprefix("r/").strip("/")
            for name in raw_subreddits.split(",")
            if name.strip()
        ]
        if not self.subreddits:
            raise RuntimeError("UWP_REDDIT_SUBREDDITS must list approved subreddits")

        import praw

        credentials = self._configured_credentials()
        client_count = len(credentials)
        quotient, remainder = divmod(len(self.subreddits), client_count)
        offset = 0
        self.reddits = []
        self.subreddit_clients = {}
        try:
            for index, (client_id, client_secret, user_agent) in enumerate(credentials):
                shard_size = quotient + (1 if index < remainder else 0)
                shard = self.subreddits[offset:offset + shard_size]
                offset += shard_size
                client = praw.Reddit(
                    client_id=client_id,
                    client_secret=client_secret,
                    user_agent=user_agent,
                    check_for_async=False,
                )
                self.reddits.append(client)
                for subreddit_name in shard:
                    self.subreddit_clients[subreddit_name] = client
        except Exception:
            self.shutdown()
            raise

        self.reddit = self.reddits[0]
        self.repository = MonitoringRepository(storage)

    def execute(self, task):
        if self.repository is None or not self.reddits:
            raise RuntimeError("Reddit collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        limit = max(1, min(int(data.get("limit", 25)), 100))
        saved = 0
        for subreddit_name in self.subreddits:
            client = self.subreddit_clients[subreddit_name]
            for post in client.subreddit(subreddit_name).new(limit=limit):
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
        return {
            "source": "reddit",
            "saved": saved,
            "subreddits": len(self.subreddits),
            "credential_clients": len(self.reddits),
        }

    def health_check(self):
        return self.repository is not None and bool(self.reddits)

    def shutdown(self):
        # Close every PRAW session; this worker remains a single sequential job.
        for client in self.reddits:
            close = getattr(client, "close", None)
            if callable(close):
                close()
        self.reddits = []
        self.reddit = None
        self.subreddit_clients = {}

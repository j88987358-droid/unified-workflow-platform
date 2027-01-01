"""Collect public Discourse topics with one bounded JSON request per poll."""
import os
import re
from datetime import datetime, timezone
from urllib.parse import urlparse, urlunparse

import requests

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class DiscourseCollectorWorker(BaseWorker):
    name = "Discourse Public Topics Collector"
    version = "1.0.0"
    DEFAULT_BASE_URL = "https://meta.discourse.org"

    def __init__(self):
        self.repository = None
        self.session = None

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Discourse collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "UnifiedWorkflowPlatform/1.0 (public topic discovery)",
            "Accept": "application/json",
        })

    @staticmethod
    def _base_url(value):
        parsed = urlparse(str(value or "").strip())
        if (
            parsed.scheme != "https" or not parsed.hostname
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/")
        ):
            raise ValueError("Discourse base_url must be an HTTPS origin without path/query")
        return f"https://{parsed.netloc.lower()}"

    @staticmethod
    def _retry_after(value):
        if not value:
            return 0
        try:
            return max(0, int(value.strip()))
        except (TypeError, ValueError):
            try:
                from email.utils import parsedate_to_datetime
                target = parsedate_to_datetime(value)
                if target.tzinfo is None:
                    target = target.replace(tzinfo=timezone.utc)
                return max(0, int((target - datetime.now(timezone.utc)).total_seconds()))
            except (TypeError, ValueError, OverflowError):
                return 0

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("Discourse collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        base_url = self._base_url(
            data.get("base_url") or os.environ.get("UWP_DISCOURSE_BASE_URL")
            or self.DEFAULT_BASE_URL
        )
        limit = max(1, min(int(data.get("limit", 20)), 100))
        category = data.get("category")
        params = {"order": "created", "ascending": "false", "per_page": limit}
        if category is not None:
            category_id = int(category)
            if category_id < 0:
                raise ValueError("category must be a non-negative Discourse category ID")
            params["category"] = category_id

        continuation = data.get("continuation_url")
        if continuation:
            parsed = urlparse(str(continuation))
            base = urlparse(base_url)
            if (
                parsed.scheme not in ("", "https")
                or (parsed.netloc and parsed.netloc.lower() != base.netloc.lower())
                or parsed.username or parsed.password or parsed.fragment
                or parsed.path not in ("/latest", "/latest.json")
            ):
                raise ValueError("Discourse continuation URL is outside the approved latest feed")
            request_url = urlunparse(("https", base.netloc, parsed.path, "", parsed.query, ""))
            request_params = None
        else:
            request_url = f"{base_url}/latest.json"
            request_params = params

        response = self.session.get(
            request_url, params=request_params, timeout=(10, 30)
        )
        if response.status_code == 429:
            return {
                "source": "discourse", "base_url": base_url, "requested": 0,
                "saved": 0, "inserted_count": 0, "duplicate_count": 0,
                "sample_record": None, "max_creation_date": None,
                "backoff_seconds": self._retry_after(response.headers.get("Retry-After")),
                "request_count": 1, "poll_status": "RATE_LIMITED", "http_status": 429,
            }
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("topic_list"), dict):
            raise RuntimeError("Discourse response is missing topic_list")
        topics = payload["topic_list"].get("topics")
        if not isinstance(topics, list):
            raise RuntimeError("Discourse response is missing topics array")

        saved = inserted = duplicates = 0
        cursor_floor = data.get("cursor_floor", data.get("cursor"))
        max_created = int(cursor_floor) if cursor_floor is not None else None
        sample = None
        for topic in topics:
            if not isinstance(topic, dict):
                continue
            topic_id = topic.get("id")
            title = topic.get("title")
            slug = topic.get("slug")
            created_at = topic.get("created_at")
            if type(topic_id) is not int or topic_id < 1 or not isinstance(title, str) or not title.strip():
                continue
            if not isinstance(slug, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", slug):
                continue
            if not isinstance(created_at, str):
                continue
            try:
                created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
                if created.tzinfo is None:
                    created = created.replace(tzinfo=timezone.utc)
                created_ts = int(created.timestamp())
            except (ValueError, OverflowError):
                continue
            max_created = max(max_created or 0, created_ts)
            record = {
                "source": "discourse", "source_id": str(topic_id),
                "source_group": urlparse(base_url).hostname,
                "title": title, "content": "",
                "author": topic.get("last_poster_username"),
                "url": f"{base_url}/t/{slug}/{topic_id}",
                "published_at": created_ts,
                "score": topic.get("like_count"),
                "num_comments": topic.get("posts_count"),
                "raw_payload": {
                    "category_id": topic.get("category_id"),
                    "reply_count": topic.get("reply_count"),
                    "views": topic.get("views"),
                },
                "collected_at": datetime.now(timezone.utc).isoformat(),
                "processing_status": "NEW",
            }
            outcome = self.repository.save_item(record)
            if outcome.get("inserted") is True:
                inserted += 1
            else:
                duplicates += 1
            sample = sample or record
            saved += 1
        more_topics_url = payload["topic_list"].get("more_topics_url")
        next_page_url = None
        if more_topics_url:
            parsed_next = urlparse(str(more_topics_url))
            base = urlparse(base_url)
            if (
                parsed_next.scheme not in ("", "https")
                or (parsed_next.netloc and parsed_next.netloc.lower() != base.netloc.lower())
                or parsed_next.username or parsed_next.password or parsed_next.fragment
                or parsed_next.path not in ("/latest", "/latest.json")
            ):
                raise RuntimeError("Discourse returned an unsafe or unsupported pagination URL")
            next_page_url = urlunparse((
                "https", base.netloc, parsed_next.path, "", parsed_next.query, ""
            ))
        return {
            "source": "discourse", "base_url": base_url,
            "next_page_url": next_page_url,
            "requested": len(topics), "saved": saved,
            "inserted_count": inserted, "duplicate_count": duplicates,
            "sample_record": sample, "max_creation_date": max_created,
            "backoff_seconds": 0, "request_count": 1,
            "poll_status": "SUCCESS", "http_status": response.status_code,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

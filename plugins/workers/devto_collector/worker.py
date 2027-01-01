"""Collect public DEV Community articles with one bounded API request per poll."""
import os
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class DevToCollectorWorker(BaseWorker):
    name = "DEV.to Public Articles Collector"
    version = "1.0.0"
    API_URL = "https://dev.to/api/articles/latest"

    def __init__(self):
        self.repository = None
        self.session = None

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for DEV.to collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "UnifiedWorkflowPlatform/1.0 (public article discovery)",
            "Accept": "application/json",
        })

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
            raise RuntimeError("DEV.to collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        limit = max(1, min(int(data.get("limit", 20)), 1000))
        tag = str(data.get("tag") or os.environ.get("UWP_DEVTO_TAG", "")).strip().lower()
        if tag and (len(tag) > 30 or not all(ch.isalnum() or ch in "_-" for ch in tag)):
            raise ValueError("Invalid DEV.to tag")
        params = {"per_page": limit, "page": 1}
        if tag:
            params["tag"] = tag
        response = self.session.get(self.API_URL, params=params, timeout=(10, 30))
        if response.status_code == 429:
            return {
                "source": "devto", "tag": tag or None, "requested": 0,
                "saved": 0, "inserted_count": 0, "duplicate_count": 0,
                "sample_record": None, "max_creation_date": None,
                "backoff_seconds": self._retry_after(response.headers.get("Retry-After")),
                "request_count": 1, "poll_status": "RATE_LIMITED", "http_status": 429,
            }
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, list):
            raise RuntimeError("DEV.to API response must be an article array")

        saved = inserted = duplicates = 0
        cursor_floor = data.get("cursor_floor", data.get("cursor"))
        max_created = int(cursor_floor) if cursor_floor is not None else None
        sample = None
        for article in payload:
            if not isinstance(article, dict):
                continue
            article_id = article.get("id")
            title = article.get("title")
            url = article.get("url")
            published = article.get("published_at") or article.get("created_at")
            if type(article_id) is not int or article_id < 1:
                continue
            if not isinstance(title, str) or not title.strip() or not isinstance(url, str):
                continue
            parsed_url = urlparse(url)
            if parsed_url.scheme != "https" or not parsed_url.hostname:
                continue
            if not isinstance(published, str):
                continue
            try:
                created = datetime.fromisoformat(published.replace("Z", "+00:00"))
                if created.tzinfo is None:
                    created = created.replace(tzinfo=timezone.utc)
                created_ts = int(created.timestamp())
            except (ValueError, OverflowError):
                continue
            max_created = max(max_created or 0, created_ts)
            cursor = data.get("cursor")
            if cursor is not None and created_ts < int(cursor):
                continue
            user = article.get("user") if isinstance(article.get("user"), dict) else {}
            record = {
                "source": "devto", "source_id": str(article_id),
                "source_group": "dev.to",
                "title": title, "content": "",
                "author": user.get("username"),
                "url": url, "published_at": created_ts,
                "score": article.get("positive_reactions_count"),
                "num_comments": article.get("comments_count"),
                "raw_payload": {
                    "tag_list": article.get("tag_list", []),
                    "reading_time_minutes": article.get("reading_time_minutes"),
                    "public_reactions_count": article.get("public_reactions_count"),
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
        return {
            "source": "devto", "tag": tag or None,
            "requested": len(payload), "saved": saved,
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

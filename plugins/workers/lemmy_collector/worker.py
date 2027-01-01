"""Collect public Lemmy posts with one bounded instance API request per poll."""
import os
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class LemmyCollectorWorker(BaseWorker):
    name = "Lemmy Public Posts Collector"
    version = "1.0.0"
    DEFAULT_BASE_URL = "https://lemmy.world"

    def __init__(self):
        self.repository = None
        self.session = None

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Lemmy collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "UnifiedWorkflowPlatform/1.0 (public post discovery)",
            "Accept": "application/json",
        })

    @staticmethod
    def _base_url(value):
        parsed = urlparse(str(value or "").strip())
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username
                or parsed.password or parsed.query or parsed.fragment
                or parsed.path not in ("", "/")):
            raise ValueError("Lemmy base_url must be an HTTPS origin without path/query")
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

    @staticmethod
    def _timestamp(value):
        if not isinstance(value, str):
            return None
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return int(parsed.timestamp())
        except (ValueError, OverflowError):
            return None

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("Lemmy collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        base_url = self._base_url(
            data.get("base_url") or os.environ.get("UWP_LEMMY_BASE_URL")
            or self.DEFAULT_BASE_URL
        )
        limit = max(1, min(int(data.get("limit", 20)), 30))
        params = {"type_": "All", "sort": "New", "limit": limit}
        page_cursor = data.get("page_cursor")
        if isinstance(page_cursor, str) and page_cursor.strip():
            params["page_cursor"] = page_cursor
        response = self.session.get(
            f"{base_url}/api/v3/post/list", params=params, timeout=(10, 30)
        )
        if response.status_code == 429:
            return {
                "source": "lemmy", "base_url": base_url, "requested": 0,
                "saved": 0, "inserted_count": 0, "duplicate_count": 0,
                "sample_record": None, "max_creation_date": None,
                "backoff_seconds": self._retry_after(response.headers.get("Retry-After")),
                "request_count": 1, "poll_status": "RATE_LIMITED", "http_status": 429,
            }
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("posts"), list):
            raise RuntimeError("Lemmy response is missing posts array")

        posts = payload["posts"]
        next_page_cursor = payload.get("next_page")
        if next_page_cursor is not None and not isinstance(next_page_cursor, str):
            raise RuntimeError("Lemmy next_page cursor must be a string")
        saved = inserted = duplicates = 0
        cursor_floor = data.get("cursor_floor", data.get("cursor"))
        try:
            max_created = max(0, int(cursor_floor)) if cursor_floor is not None else None
        except (TypeError, ValueError):
            raise ValueError("Lemmy cursor_floor must be an integer timestamp")
        sample = None
        for entry in posts:
            if not isinstance(entry, dict):
                continue
            post = entry.get("post") if isinstance(entry.get("post"), dict) else {}
            creator = entry.get("creator") if isinstance(entry.get("creator"), dict) else {}
            community = entry.get("community") if isinstance(entry.get("community"), dict) else {}
            post_id = post.get("id")
            title = post.get("name")
            published = post.get("published")
            if type(post_id) is not int or post_id < 1:
                continue
            if not isinstance(title, str) or not title.strip():
                continue
            created_ts = self._timestamp(published)
            if created_ts is None:
                continue
            max_created = max(max_created or 0, created_ts)
            candidate_url = post.get("ap_id") or post.get("url")
            if not isinstance(candidate_url, str) or not candidate_url.strip():
                candidate_url = f"{base_url}/post/{post_id}"
            parsed_url = urlparse(candidate_url)
            if parsed_url.scheme != "https" or not parsed_url.hostname:
                candidate_url = f"{base_url}/post/{post_id}"
            counts = entry.get("counts") if isinstance(entry.get("counts"), dict) else {}
            record = {
                "source": "lemmy", "source_id": str(post_id),
                "source_group": community.get("name") or urlparse(base_url).hostname,
                "source_instance": urlparse(base_url).hostname,
                "title": title, "content": post.get("body") or "",
                "author": creator.get("name"),
                "url": candidate_url, "published_at": created_ts,
                "score": counts.get("score"),
                "num_comments": counts.get("comments"),
                "raw_payload": {
                    "community_id": community.get("id"),
                    "community_name": community.get("name"),
                    "instance": urlparse(base_url).hostname,
                    "nsfw": post.get("nsfw"),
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
            "source": "lemmy", "base_url": base_url,
            "requested": len(posts), "saved": saved,
            "inserted_count": inserted, "duplicate_count": duplicates,
            "sample_record": sample, "max_creation_date": max_created,
            "next_page_cursor": next_page_cursor,
            "backoff_seconds": 0, "request_count": 1,
            "poll_status": "SUCCESS", "http_status": response.status_code,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

"""Collect public Hacker News stories through Algolia's date-ordered search API."""
import os
import re
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests
from email.utils import parsedate_to_datetime

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


def _normalize_story_url(value):
    """Extract one URL from repeated Markdown wrappers without altering real link labels."""
    if not isinstance(value, str):
        return value
    candidate = value.strip()
    urls = re.findall(r"https?://[^\s\[\]()\\]+", candidate)
    if not urls or len({url.rstrip("/") for url in urls}) != 1:
        return value
    remainder = re.sub(r"https?://[^\s\[\]()\\]+", "", candidate)
    if re.fullmatch(r"[\[\]()\\]*", remainder) is None:
        return value
    return urls[0]


class HackerNewsCollectorWorker(BaseWorker):
    name = "Hacker News Algolia Search Collector"
    version = "2.0.0"
    SEARCH_URL = "https://hn.algolia.com/api/v1/search_by_date"

    def __init__(self):
        self.repository = None
        self.session = None
        self.limit = 30

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Hacker News collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        # The global source scheduler owns retries/backoff. Do not hide
        # multiple HTTP attempts inside requests: policy is one request/poll.
        self.session.headers.update({"User-Agent": "UnifiedWorkflowPlatform/1.0"})
        self.limit = max(1, min(int(os.environ.get("UWP_HN_STORY_LIMIT", "30")), 100))

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("Hacker News collector is not initialized")

        data = task.get("payload", {}).get("data", {})
        limit = max(1, min(int(data.get("limit", self.limit)), 100))
        query = str(data.get("query", "automation") or "").strip()
        page = max(0, int(data.get("page", 0)))
        params = {
            "tags": "story",
            "hitsPerPage": limit,
            "page": page,
        }
        if query:
            params["query"] = query
        after = data.get("after")
        if after is not None:
            params["numericFilters"] = f"created_at_i>{max(0, int(after))}"

        response = self.session.get(
            f"{self.SEARCH_URL}?{urlencode(params)}",
            timeout=(10, 30),
        )
        status_code = int(getattr(response, "status_code", 200))
        response_headers = getattr(response, "headers", {}) or {}
        if status_code == 429:
            retry_after = 0
            raw_retry_after = response_headers.get("Retry-After")
            if raw_retry_after:
                try:
                    retry_after = max(0, int(raw_retry_after.strip()))
                except (TypeError, ValueError):
                    try:
                        retry_at = parsedate_to_datetime(raw_retry_after)
                        if retry_at.tzinfo is None:
                            retry_at = retry_at.replace(tzinfo=timezone.utc)
                        retry_after = max(
                            0,
                            int((retry_at - datetime.now(timezone.utc)).total_seconds()),
                        )
                    except (TypeError, ValueError, OverflowError):
                        retry_after = 0
            return {
                "source": "hackernews",
                "mode": "algolia_search_by_date",
                "requested": 0,
                "saved": 0,
                "inserted_count": 0,
                "duplicate_count": 0,
                "sample_record": None,
                "max_created_at_i": None,
                "request_count": 1,
                "poll_status": "RATE_LIMITED",
                "http_status": 429,
                "backoff_seconds": retry_after,
            }
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("hits"), list):
            raise RuntimeError("Hacker News Algolia response is missing the hits array")

        hits = payload["hits"]
        saved = 0
        inserted_count = 0
        duplicate_count = 0
        sample_record = None
        max_created_at_i = None
        non_dict_hit_count = 0
        missing_object_id_count = 0
        invalid_object_id_count = 0
        for hit in hits:
            if not isinstance(hit, dict):
                non_dict_hit_count += 1
                continue
            # Algolia comment hits expose story_id/comment_text; never persist
            # them as standalone stories, even if a mocked or malformed response
            # includes them despite the tags=story filter.
            if "comment_text" in hit or "story_id" in hit:
                continue
            object_id = hit.get("objectID")
            if object_id is None:
                missing_object_id_count += 1
                continue
            source_id = str(object_id).split("_", 1)[0]
            if not source_id.isdigit():
                invalid_object_id_count += 1
                continue
            created_at_i = hit.get("created_at_i")
            if isinstance(created_at_i, (int, float)):
                max_created_at_i = max(max_created_at_i or 0, int(created_at_i))
            title = hit.get("title") or ""
            original_url = hit.get("url") or hit.get("story_url")
            normalized_url = _normalize_story_url(original_url)
            story_url = normalized_url or f"https://news.ycombinator.com/item?id={source_id}"
            raw_payload = dict(hit)
            if normalized_url:
                raw_payload["url"] = normalized_url
            record = {
                "source": "hackernews",
                "source_id": source_id,
                "title": str(title),
                "content": str(hit.get("story_text") or ""),
                "author": hit.get("author"),
                "url": story_url,
                "published_at": hit.get("created_at_i"),
                "score": hit.get("points"),
                "num_comments": hit.get("num_comments"),
                "raw_payload": raw_payload,
                "collected_at": datetime.now(timezone.utc).isoformat(),
                "processing_status": "NEW",
            }
            upsert_result = self.repository.save_item(record)
            if upsert_result.get("inserted") is True:
                inserted_count += 1
            else:
                duplicate_count += 1
            if sample_record is None:
                sample_record = record
            saved += 1

        nb_pages = max(0, int(payload.get("nbPages", 0)))
        return {
            "source": "hackernews",
            "mode": "algolia_search_by_date",
            "query": query,
            "page": page,
            "next_page": page + 1 if page + 1 < nb_pages else None,
            "nb_pages": nb_pages,
            "requested": len(hits),
            "non_dict_hit_count": non_dict_hit_count,
            "missing_object_id_count": missing_object_id_count,
            "invalid_object_id_count": invalid_object_id_count,
            "saved": saved,
            "inserted_count": inserted_count,
            "duplicate_count": duplicate_count,
            "sample_record": sample_record,
            "max_created_at_i": max_created_at_i,
            "request_count": 1,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

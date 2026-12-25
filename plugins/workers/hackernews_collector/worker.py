"""Collect public Hacker News stories through Algolia's date-ordered search API."""
import os
import re
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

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
        retry = Retry(
            total=4,
            connect=4,
            read=4,
            status=4,
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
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
        filtered_non_story_count = 0
        filtered_hit_key_samples = []
        for hit in hits:
            if not isinstance(hit, dict):
                non_dict_hit_count += 1
                continue
            # Algolia comment hits expose story_id/comment_text; never persist
            # them as standalone stories, even if a mocked or malformed response
            # includes them despite the tags=story filter.
            if "comment_text" in hit or "story_id" in hit:
                filtered_non_story_count += 1
                if len(filtered_hit_key_samples) < 3:
                    filtered_hit_key_samples.append(sorted(hit.keys()))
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
            "filtered_non_story_count": filtered_non_story_count,
            "filtered_hit_key_samples": filtered_hit_key_samples,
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

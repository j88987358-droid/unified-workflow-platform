"""Collect public Hacker News stories using the official Firebase API."""
import os
import re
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
    # Treat brackets, parentheses, and backslashes as wrapper syntax, not URL characters.
    urls = re.findall(r"https?://[^\s\[\]()\\]+", candidate)
    if not urls:
        return value
    if len({url.rstrip("/") for url in urls}) != 1:
        return value

    remainder = re.sub(r"https?://[^\s\[\]()\\]+", "", candidate)
    if re.fullmatch(r"[\[\]()\\]*", remainder) is None:
        return value
    return urls[0]

class HackerNewsCollectorWorker(BaseWorker):
    name = "Hacker News Public Story Collector"
    version = "1.0.0"
    API_ROOT = "https://hacker-news.firebaseio.com/v0"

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
        response = self.session.get(f"{self.API_ROOT}/topstories.json", timeout=(10, 30))
        response.raise_for_status()
        story_ids = response.json()[:limit]
        saved = 0
        markdown_url_inputs = 0
        normalized_url_outputs = 0
        for story_id in story_ids:
            item_response = self.session.get(
                f"{self.API_ROOT}/item/{int(story_id)}.json",
                timeout=(10, 30),
            )
            item_response.raise_for_status()
            item = item_response.json()
            if not isinstance(item, dict) or item.get("type") != "story" or item.get("deleted") or item.get("dead"):
                continue
            raw_payload = dict(item)
            original_url = item.get("url")
            if isinstance(original_url, str) and original_url.lstrip().startswith("[") and "](" in original_url:
                markdown_url_inputs += 1
            normalized_url = _normalize_story_url(original_url)
            if isinstance(original_url, str) and normalized_url != original_url:
                normalized_url_outputs += 1
            if normalized_url:
                raw_payload["url"] = normalized_url
            self.repository.save_item({
                "source": "hackernews",
                "source_id": str(item["id"]),
                "title": str(item.get("title") or ""),
                "content": str(item.get("text") or ""),
                "author": item.get("by"),
                "url": normalized_url or f"https://news.ycombinator.com/item?id={item['id']}",
                "published_at": item.get("time"),
                "score": item.get("score"),
                "num_comments": item.get("descendants"),
                "raw_payload": raw_payload,
            })
            saved += 1
        return {
            "source": "hackernews",
            "saved": saved,
            "requested": len(story_ids),
            "markdown_url_inputs": markdown_url_inputs,
            "normalized_url_outputs": normalized_url_outputs,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

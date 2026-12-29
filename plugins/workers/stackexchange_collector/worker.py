"""Collect public Stack Exchange questions with one bounded API request per poll."""
import os
from datetime import datetime, timezone

import requests

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class StackExchangeCollectorWorker(BaseWorker):
    name = "Stack Exchange Public Questions Collector"
    version = "1.0.0"
    API_URL = "https://api.stackexchange.com/2.3/search/advanced"

    def __init__(self):
        self.repository = None
        self.session = None

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Stack Exchange collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "UnifiedWorkflowPlatform/1.0 (public question discovery)",
            "Accept": "application/json",
        })

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("Stack Exchange collector is not initialized")

        data = task.get("payload", {}).get("data", {})
        site = str(data.get("site") or os.environ.get(
            "UWP_STACKEXCHANGE_SITE", "stackoverflow"
        )).strip().lower()
        if not site or len(site) > 64 or any(ch not in "abcdefghijklmnopqrstuvwxyz0123456789.-" for ch in site):
            raise ValueError("Invalid Stack Exchange site parameter")

        query = str(data.get("query") or "automation workflow manual process").strip()
        if not query:
            raise ValueError("A bounded Stack Exchange search query is required")
        tags = data.get("tags") or []
        if isinstance(tags, str):
            tags = [part.strip() for part in tags.split(";") if part.strip()]
        if not isinstance(tags, list) or any(
            not isinstance(tag, str) or not tag.strip() or ";" in tag
            for tag in tags
        ):
            raise ValueError("tags must be a list of non-empty tag names")
        tags = tags[:5]

        limit = max(1, min(int(data.get("limit", 30)), 100))
        params = {
            "site": site,
            "q": query,
            "pagesize": limit,
            "page": 1,
            "order": "desc",
            "sort": "creation",
            "filter": "default",
        }
        if tags:
            params["tagged"] = ";".join(tags)
        fromdate = data.get("fromdate")
        if fromdate is not None:
            params["fromdate"] = max(0, int(fromdate))
        api_key = os.environ.get("STACKEXCHANGE_API_KEY", "").strip()
        if api_key:
            params["key"] = api_key

        response = self.session.get(
            self.API_URL,
            params=params,
            timeout=(10, 30),
        )
        if response.status_code == 429:
            # Treat rate limiting as a handled poll outcome so the runner can
            # persist the provider's requested delay instead of losing it in
            # a generic task exception.
            payload = {}
            try:
                candidate = response.json()
                if isinstance(candidate, dict):
                    payload = candidate
            except (ValueError, requests.exceptions.JSONDecodeError):
                pass
            provider_backoff = payload.get("backoff")
            if type(provider_backoff) is not int or provider_backoff < 0:
                provider_backoff = 0
            retry_after = 0
            retry_header = response.headers.get("Retry-After")
            if retry_header:
                try:
                    retry_after = max(0, int(retry_header.strip()))
                except (TypeError, ValueError):
                    try:
                        from email.utils import parsedate_to_datetime
                        retry_at = parsedate_to_datetime(retry_header)
                        if retry_at.tzinfo is None:
                            retry_at = retry_at.replace(tzinfo=timezone.utc)
                        retry_after = max(
                            0,
                            int((retry_at - datetime.now(timezone.utc)).total_seconds()),
                        )
                    except (TypeError, ValueError, OverflowError):
                        retry_after = 0
            return {
                "source": "stack_exchange",
                "site": site,
                "query": query,
                "requested": 0,
                "saved": 0,
                "inserted_count": 0,
                "duplicate_count": 0,
                "sample_record": None,
                "max_creation_date": None,
                "backoff_seconds": max(provider_backoff, retry_after),
                "quota_remaining": payload.get("quota_remaining"),
                "quota_max": payload.get("quota_max"),
                "request_count": 1,
                "poll_status": "RATE_LIMITED",
                "http_status": 429,
            }
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise RuntimeError("Stack Exchange API returned an invalid response")
        if payload.get("error_id") is not None:
            raise RuntimeError(
                "Stack Exchange API error "
                f"{payload.get('error_id')}: {payload.get('error_name', 'unknown')}"
            )
        items = payload.get("items")
        if not isinstance(items, list):
            raise RuntimeError("Stack Exchange API response is missing the items array")

        saved = 0
        inserted_count = 0
        duplicate_count = 0
        max_creation_date = None
        sample_record = None
        for item in items:
            if not isinstance(item, dict):
                continue
            question_id = item.get("question_id")
            creation_date = item.get("creation_date")
            link = item.get("link")
            title = item.get("title")
            if (
                type(question_id) is not int or question_id < 1
                or type(creation_date) is not int or creation_date < 0
                or not isinstance(link, str) or not link.startswith("https://")
                or not isinstance(title, str) or not title.strip()
            ):
                continue
            max_creation_date = max(max_creation_date or 0, creation_date)
            record = {
                "source": "stack_exchange",
                "source_id": str(question_id),
                "source_group": site,
                "title": title,
                "content": "",
                "author": (
                    item.get("owner", {}).get("display_name")
                    if isinstance(item.get("owner"), dict) else None
                ),
                "url": link,
                "published_at": creation_date,
                "score": item.get("score"),
                "num_comments": item.get("answer_count"),
                "raw_payload": {
                    "site": site,
                    "tags": item.get("tags", []),
                    "last_activity_date": item.get("last_activity_date"),
                    "is_answered": item.get("is_answered"),
                    "view_count": item.get("view_count"),
                },
                "collected_at": datetime.now(timezone.utc).isoformat(),
                "processing_status": "NEW",
            }
            outcome = self.repository.save_item(record)
            if outcome.get("inserted") is True:
                inserted_count += 1
            else:
                duplicate_count += 1
            if sample_record is None:
                sample_record = record
            saved += 1

        backoff_seconds = payload.get("backoff")
        if type(backoff_seconds) is not int or backoff_seconds < 0:
            backoff_seconds = 0
        quota_remaining = payload.get("quota_remaining")
        quota_max = payload.get("quota_max")
        return {
            "source": "stack_exchange",
            "site": site,
            "query": query,
            "requested": len(items),
            "saved": saved,
            "inserted_count": inserted_count,
            "duplicate_count": duplicate_count,
            "sample_record": sample_record,
            "max_creation_date": max_creation_date,
            "backoff_seconds": backoff_seconds,
            "quota_remaining": quota_remaining,
            "quota_max": quota_max,
            "request_count": 1,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

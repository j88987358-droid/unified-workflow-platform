"""Collect public GitHub issues with one bounded Search API request per poll."""
import os
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


def _parse_timestamp(value):
    """Parse an ISO-8601 timestamp and return an aware UTC datetime."""
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(max(0, int(value)), timezone.utc)
    if not isinstance(value, str) or not value.strip():
        return None
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("since timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def _epoch_seconds(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("GitHub updated_at timestamp must include a timezone")
    return int(parsed.astimezone(timezone.utc).timestamp())


class GitHubIssuesCollectorWorker(BaseWorker):
    name = "GitHub Issues Public Search Collector"
    version = "1.0.0"
    SEARCH_URL = "https://api.github.com/search/issues"
    DEFAULT_QUERY = '(automation OR workflow OR "manual process" OR "data entry")'

    def __init__(self):
        self.repository = None
        self.session = None
        self.limit = 30

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for GitHub Issues collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        # One HTTP attempt per scheduled poll. The shared source scheduler
        # owns backoff; hidden adapter retries would exceed the request budget.
        self.session.headers.update({
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "UnifiedWorkflowPlatform/1.0",
        })
        # Deliberately do not authenticate this collector: an authenticated
        # token could expose private repositories/issues, violating the
        # public-only source policy. Unauthenticated Search API quota is
        # bounded by the one-request-per-poll scheduler.
        self.limit = max(1, min(int(os.environ.get("UWP_GITHUB_ISSUE_LIMIT", "30")), 100))

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("GitHub Issues collector is not initialized")

        data = task.get("payload", {}).get("data", {})
        limit = max(1, min(int(data.get("limit", self.limit)), 100))
        query = str(data.get("query", self.DEFAULT_QUERY) or self.DEFAULT_QUERY).strip()
        if not query:
            query = self.DEFAULT_QUERY

        # GitHub's issue-search updated qualifier is date-granular. Keep the
        # scheduler's overlap window and rely on source+ID upsert for duplicates.
        since = _parse_timestamp(data.get("since"))
        scan_until = _parse_timestamp(data.get("scan_until"))
        page = max(1, min(int(data.get("page", 1)), 10))
        query_parts = [query, "is:issue"]
        if since is not None:
            query_parts.append(f"updated:>={since.isoformat(timespec='seconds')}")
        if scan_until is not None:
            query_parts.append(f"updated:<={scan_until.isoformat(timespec='seconds')}")
        search_query = " ".join(query_parts)
        params = {
            "q": search_query,
            "sort": "updated",
            "order": "asc",
            "per_page": limit,
            "page": page,
        }
        headers = data.get("request_headers")
        if not isinstance(headers, dict):
            headers = {}

        response = self.session.get(
            f"{self.SEARCH_URL}?{urlencode(params)}",
            headers=headers,
            timeout=(10, 30),
        )
        status_code = int(response.status_code)
        response_headers = getattr(response, "headers", {}) or {}
        etag = response_headers.get("ETag")
        last_modified = response_headers.get("Last-Modified")

        if status_code == 304:
            return {
                "source": "github_issues",
                "mode": "search_issues",
                "query": search_query,
                "requested": 0,
                "saved": 0,
                "inserted_count": 0,
                "duplicate_count": 0,
                "max_updated_at_epoch": None,
                "request_count": 1,
                "status_code": 304,
                "etag": etag,
                "last_modified": last_modified,
                "not_modified": True,
            }

        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise RuntimeError("GitHub Search API response is missing the items array")

        saved = 0
        inserted_count = 0
        duplicate_count = 0
        skipped_pull_requests = 0
        max_updated_at_epoch = None
        sample_record = None

        for issue in payload["items"]:
            if not isinstance(issue, dict):
                continue
            # Keep this public-only invariant even if the API query changes.
            if "pull_request" in issue:
                skipped_pull_requests += 1
                continue
            repository_url = str(issue.get("repository_url") or "")
            html_url = str(issue.get("html_url") or "")
            if not repository_url.startswith("https://api.github.com/repos/"):
                continue
            if not html_url.startswith("https://github.com/"):
                continue
            issue_number = issue.get("number")
            if issue_number is None:
                continue

            updated_at = issue.get("updated_at")
            updated_epoch = _epoch_seconds(updated_at)
            if updated_epoch is not None:
                max_updated_at_epoch = max(max_updated_at_epoch or 0, updated_epoch)

            repository_name = repository_url.removeprefix(
                "https://api.github.com/repos/"
            )
            title = str(issue.get("title") or "")
            body = str(issue.get("body") or "")
            labels = [
                str(label.get("name"))
                for label in issue.get("labels", [])
                if isinstance(label, dict) and label.get("name") is not None
            ]
            user = issue.get("user") or {}
            record = {
                "source": "github_issues",
                "source_id": f"{repository_name}#{issue_number}",
                "title": title,
                "content": body,
                "author": user.get("login") if isinstance(user, dict) else None,
                "url": html_url,
                "published_at": issue.get("created_at"),
                "updated_at": updated_at,
                "score": issue.get("comments", 0),
                "num_comments": issue.get("comments", 0),
                "raw_payload": {
                    "repository": repository_name,
                    "state": issue.get("state"),
                    "labels": labels,
                    "locked": issue.get("locked"),
                    "comments": issue.get("comments", 0),
                },
                "collected_at": datetime.now(timezone.utc).isoformat(),
                "processing_status": "NEW",
            }
            result = self.repository.save_item(record)
            if result.get("inserted") is True:
                inserted_count += 1
            else:
                duplicate_count += 1
            if sample_record is None:
                sample_record = record
            saved += 1

        return {
            "source": "github_issues",
            "mode": "search_issues",
            "query": search_query,
            "requested": len(payload["items"]),
            "saved": saved,
            "inserted_count": inserted_count,
            "duplicate_count": duplicate_count,
            "skipped_pull_requests": skipped_pull_requests,
            "max_updated_at_epoch": max_updated_at_epoch,
            "request_count": 1,
            "status_code": status_code,
            "etag": etag,
            "last_modified": last_modified,
            "conditional_headers_sent": sorted(headers.keys()),
            "incomplete_results": bool(payload.get("incomplete_results", False)),
            "page": page,
            "total_count": int(payload.get("total_count", 0) or 0),
            "scan_until": data.get("scan_until"),
            "scan_since": data.get("since"),
            "scan_complete": (
                not bool(payload.get("incomplete_results", False))
                and (
                    len(payload["items"]) < limit
                    or page * limit >= int(payload.get("total_count", 0) or 0)
                    or page >= 10
                )
            ),
            "next_page": page + 1,
            "sample_record": sample_record,
        }

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

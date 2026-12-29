"""Collect public Mastodon statuses through streaming or bounded REST polling."""
import json
import os
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.parse import urlparse

import requests
from websocket import create_connection, WebSocketTimeoutException

from platform_core.contracts.base_worker import BaseWorker
from platform_core.monitoring.monitoring_repository import MonitoringRepository


class _TextExtractor(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        if data and data.strip():
            self.parts.append(data.strip())


class MastodonCollectorWorker(BaseWorker):
    name = "Mastodon Public Status Collector"
    version = "1.0.0"
    DEFAULT_BASE_URL = "https://mastodon.social"

    def __init__(self):
        self.repository = None
        self.session = None

    def initialize(self, context):
        storage = context.get("storage")
        if storage is None:
            raise RuntimeError("Shared storage is required for Mastodon collection")
        self.repository = MonitoringRepository(storage)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "UnifiedWorkflowPlatform/1.0 (public status discovery)",
            "Accept": "application/json",
        })
        token = os.environ.get("MASTODON_ACCESS_TOKEN", "").strip()
        if token:
            self.session.headers["Authorization"] = f"Bearer {token}"

    @staticmethod
    def _base_url(value):
        parsed = urlparse(str(value or "").strip())
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username
                or parsed.password or parsed.query or parsed.fragment
                or parsed.path not in ("", "/")):
            raise ValueError("Mastodon base_url must be an HTTPS origin without path/query")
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

    @staticmethod
    def _plain_text(value):
        parser = _TextExtractor()
        parser.feed(value if isinstance(value, str) else "")
        return " ".join(parser.parts)

    def _record_status(self, status, base_url):
        if not isinstance(status, dict):
            return None
        status_id = status.get("id")
        created = self._timestamp(status.get("created_at"))
        url = status.get("url")
        if not isinstance(status_id, str) or not status_id.isdigit() or created is None:
            return None
        parsed_url = urlparse(url or "")
        if parsed_url.scheme != "https" or not parsed_url.hostname:
            return None
        account = status.get("account") if isinstance(status.get("account"), dict) else {}
        tags = status.get("tags") if isinstance(status.get("tags"), list) else []
        record = {
            "source": "mastodon",
            "source_id": status_id,
            "source_group": urlparse(base_url).hostname,
            "title": self._plain_text(status.get("content"))[:500],
            "content": status.get("content") or "",
            "author": account.get("acct") or account.get("username"),
            "url": url,
            "published_at": created,
            "score": status.get("favourites_count"),
            "num_comments": status.get("replies_count"),
            "raw_payload": {
                "instance": urlparse(base_url).hostname,
                "reblogs_count": status.get("reblogs_count"),
                "language": status.get("language"),
                "tags": [t.get("name") for t in tags[:20] if isinstance(t, dict)],
                "visibility": status.get("visibility"),
            },
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "processing_status": "NEW",
        }
        outcome = self.repository.save_item(record)
        return record, outcome.get("inserted") is True

    def _save_statuses(self, statuses, base_url):
        saved = inserted = duplicates = 0
        cursor = None
        sample = None
        for status in statuses:
            parsed = self._record_status(status, base_url)
            if parsed is None:
                continue
            record, was_inserted = parsed
            saved += 1
            inserted += int(was_inserted)
            duplicates += int(not was_inserted)
            sample = sample or record
            cursor = max(cursor or 0, record["published_at"])
        return {
            "source": "mastodon", "base_url": base_url,
            "requested": len(statuses), "saved": saved,
            "inserted_count": inserted, "duplicate_count": duplicates,
            "sample_record": sample, "max_creation_date": cursor,
        }

    def _poll(self, base_url, limit, since_id=None):
        params = {"limit": limit}
        if since_id is not None and str(since_id).strip().isdigit():
            params["since_id"] = str(since_id).strip()
        response = self.session.get(
            f"{base_url}/api/v1/timelines/public",
            params=params,
            timeout=(10, 30),
        )
        if response.status_code == 429:
            return {
                "source": "mastodon", "base_url": base_url, "requested": 0,
                "saved": 0, "inserted_count": 0, "duplicate_count": 0,
                "sample_record": None, "max_creation_date": None,
                "backoff_seconds": self._retry_after(response.headers.get("Retry-After")),
                "request_count": 1, "poll_status": "RATE_LIMITED", "http_status": 429,
                "collection_mode": "poll",
                "last_status_id": since_id,
            }
        if response.status_code >= 400:
            detail = (response.text or "")[:500].replace("\\n", " ")
            raise RuntimeError(f"Mastodon timeline HTTP {response.status_code}: {detail}")
        statuses = response.json()
        if not isinstance(statuses, list):
            raise RuntimeError("Mastodon public timeline response must be an array")
        request_count = 1
        collection_source = "public"
        if not statuses:
            tag = os.environ.get("UWP_MASTODON_FALLBACK_TAG", "technology").strip()
            if not tag or not tag.replace("_", "").isalnum():
                raise ValueError("UWP_MASTODON_FALLBACK_TAG must be an alphanumeric hashtag")
            response = self.session.get(
                f"{base_url}/api/v1/timelines/tag/{tag}",
                params=params,
                timeout=(10, 30),
            )
            request_count += 1
            if response.status_code == 429:
                return {
                    "source": "mastodon", "base_url": base_url, "requested": 0,
                    "saved": 0, "inserted_count": 0, "duplicate_count": 0,
                    "sample_record": None, "max_creation_date": None,
                    "backoff_seconds": self._retry_after(response.headers.get("Retry-After")),
                    "request_count": request_count, "poll_status": "RATE_LIMITED",
                    "http_status": 429, "collection_mode": "poll",
                    "collection_source": "tag",
                }
            if response.status_code >= 400:
                detail = (response.text or "")[:500].replace("\\n", " ")
                raise RuntimeError(f"Mastodon tag timeline HTTP {response.status_code}: {detail}")
            statuses = response.json()
            if not isinstance(statuses, list):
                raise RuntimeError("Mastodon tag timeline response must be an array")
            collection_source = f"tag:{tag}"
        result = self._save_statuses(statuses, base_url)
        result.update({
            "backoff_seconds": 0, "request_count": request_count,
            "poll_status": "SUCCESS", "http_status": response.status_code,
            "collection_mode": "poll", "collection_source": collection_source,
            "last_status_id": max(
                (str(item.get("id")) for item in statuses
                 if isinstance(item, dict) and str(item.get("id", "")).isdigit()),
                key=int,
                default=since_id,
            ),
        })
        return result

    def _stream_once(self, base_url, limit, duration_seconds):
        parsed = urlparse(base_url)
        stream_url = f"wss://{parsed.netloc}/api/v1/streaming?stream=public:local"
        headers = []
        token = os.environ.get("MASTODON_ACCESS_TOKEN", "").strip()
        if token:
            headers.append(f"Authorization: Bearer {token}")
        ws = create_connection(stream_url, timeout=5, header=headers)
        statuses = []
        deadline = time.monotonic() + duration_seconds
        try:
            while len(statuses) < limit and time.monotonic() < deadline:
                try:
                    message = ws.recv()
                except WebSocketTimeoutException:
                    break
                if not message:
                    continue
                event = json.loads(message)
                if not isinstance(event, dict) or event.get("event") != "update":
                    continue
                payload = event.get("payload")
                if isinstance(payload, str):
                    try:
                        payload = json.loads(payload)
                    except ValueError:
                        continue
                if isinstance(payload, dict):
                    statuses.append(payload)
        finally:
            ws.close()
        result = self._save_statuses(statuses, base_url)
        result.update({
            "backoff_seconds": 0, "request_count": 0,
            "poll_status": "SUCCESS", "http_status": None,
            "collection_mode": "stream",
        })
        return result

    def execute(self, task):
        if self.repository is None or self.session is None:
            raise RuntimeError("Mastodon collector is not initialized")
        data = task.get("payload", {}).get("data", {})
        base_url = self._base_url(
            data.get("base_url") or os.environ.get("UWP_MASTODON_BASE_URL")
            or self.DEFAULT_BASE_URL
        )
        limit = max(1, min(int(data.get("limit", 20)), 40))
        mode = str(data.get("mode", "poll")).lower()
        if mode in {"stream", "stream_with_poll_fallback"}:
            duration = max(5, min(int(data.get("stream_seconds", 20)), 25))
            try:
                streamed = self._stream_once(base_url, limit, duration)
                if streamed.get("saved", 0) > 0:
                    return streamed
            except Exception as exc:
                stream_error = type(exc).__name__
            else:
                stream_error = "NoStreamEvents"
            fallback = self._poll(base_url, limit, since_id=data.get("last_status_id"))
            fallback["stream_fallback"] = True
            fallback["stream_error_type"] = stream_error
            return fallback
        if mode != "poll":
            raise ValueError("mode must be 'poll' or 'stream'")
        return self._poll(base_url, limit, since_id=data.get("last_status_id"))

    def health_check(self):
        return self.repository is not None and self.session is not None

    def shutdown(self):
        if self.session is not None:
            self.session.close()
        self.session = None

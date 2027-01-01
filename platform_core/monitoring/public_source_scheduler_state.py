"""Fenced, Google-Sheets-backed state for public-source polling schedules."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone


class PublicSourceSchedulerState:
    """Persist per-source cursors, cadence and retry state.

    Production callers must supply the active global-runner fencing context.
    Local tests may use an atomic_update-capable in-memory adapter.
    """

    STORAGE_KEY = "public_source_scheduler:v1"
    DEFAULT_STATE = {
        "enabled": True,
        "last_cursor": None,
        "continuation": None,
        "last_success_at": None,
        "next_due_at": None,
        "last_error": None,
        "consecutive_failures": 0,
        "retry_after": None,
        "etag": None,
        "last_modified": None,
        "last_poll_status": None,
        "last_request_count": 0,
        "active_task_id": None,
        "last_task_id": None,
        "github_search_page": 1,
        "github_search_since": None,
        "github_search_until": None,
        "github_search_max_updated_at": None,
        "github_search_pending_windows": [],
        "github_search_incomplete_attempts": 0,
        "updated_at": None,
    }

    def __init__(self, storage, fencing_context=None, clock=None):
        if storage is None:
            raise ValueError("storage is required")
        self.storage = storage
        self.fencing_context = fencing_context
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        if fencing_context is not None:
            if (
                len(fencing_context) != 2
                or not fencing_context[0]
                or type(fencing_context[1]) is not int
                or fencing_context[1] < 1
                or not callable(getattr(storage, "fenced_atomic_update", None))
            ):
                raise RuntimeError("valid server-enforced runner fencing is required")
        elif not callable(getattr(storage, "atomic_update", None)):
            raise RuntimeError("scheduler storage must support atomic updates")

    @staticmethod
    def _iso(value):
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        elif isinstance(value, datetime):
            parsed = value
        else:
            raise ValueError("timestamp must be a datetime or ISO-8601 string")
        if parsed.tzinfo is None:
            raise ValueError("timestamp must include a timezone")
        return parsed.astimezone(timezone.utc).isoformat()

    def _mutate(self, updater):
        if self.fencing_context is not None:
            owner, token = self.fencing_context
            return self.storage.fenced_atomic_update(
                self.STORAGE_KEY, updater, owner, token
            )
        return self.storage.atomic_update(self.STORAGE_KEY, updater)

    def get_all(self):
        value = self.storage.get(self.STORAGE_KEY)
        return deepcopy(value) if isinstance(value, dict) else {}

    def get(self, source_id):
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError("source_id is required")
        state = self.get_all().get(source_id)
        return {**self.DEFAULT_STATE, **(state or {})}

    def register_sources(self, sources):
        """Register configured sources without overwriting saved cursors/state."""
        normalized = {}
        for source in sources:
            source_id = source.get("id")
            interval = source.get("target_interval_seconds")
            if not isinstance(source_id, str) or not source_id.strip():
                raise ValueError("each source requires a non-empty id")
            if type(interval) is not int or interval < 1:
                raise ValueError(f"source {source_id!r} requires a positive interval")
            normalized[source_id] = {
                "enabled": bool(source.get("enabled", True)),
                "target_interval_seconds": interval,
            }

        def apply(current):
            state = current if isinstance(current, dict) else {}
            for source_id, config in normalized.items():
                previous = state.get(source_id, {})
                merged = {**self.DEFAULT_STATE, **previous}
                merged["enabled"] = config["enabled"]
                merged["target_interval_seconds"] = config["target_interval_seconds"]
                merged["updated_at"] = self._iso(self.clock())
                state[source_id] = merged
            return state

        return self._mutate(apply)

    def due_sources(self, now=None):
        current = self._iso(now or self.clock())
        due = []
        for source_id, state in self.get_all().items():
            if not state.get("enabled", True):
                continue
            next_due = state.get("retry_after") or state.get("next_due_at")
            if next_due is None or self._iso(next_due) <= current:
                due.append(source_id)
        return sorted(due)

    def request_headers(self, source_id):
        """Return conditional GET headers saved from the previous response."""
        state = self.get(source_id)
        headers = {}
        if state.get("etag"):
            headers["If-None-Match"] = state["etag"]
        if state.get("last_modified"):
            headers["If-Modified-Since"] = state["last_modified"]
        return headers

    def record_task_scheduled(self, source_id, task_id):
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("task_id is required")

        def apply(current):
            state = current if isinstance(current, dict) else {}
            item = {**self.DEFAULT_STATE, **state.get(source_id, {})}
            active = item.get("active_task_id")
            if active and active != task_id:
                raise RuntimeError(f"source {source_id!r} already has an active task")
            item["active_task_id"] = task_id
            item["updated_at"] = self._iso(self.clock())
            state[source_id] = item
            return state

        return self._mutate(apply)[source_id]

    def record_success(
        self, source_id, cursor=None, now=None, etag=None,
        last_modified=None, status_code=200, request_count=1, task_id=None,
        retry_after_seconds=None, continuation=None,
    ):
        timestamp = self._iso(now or self.clock())
        if type(request_count) is not int or request_count < 0:
            raise ValueError("request_count must be a non-negative integer")
        if type(status_code) is not int or status_code < 100 or status_code > 599:
            raise ValueError("status_code must be a valid HTTP status")
        if retry_after_seconds is not None and (
            type(retry_after_seconds) is not int or retry_after_seconds < 0
        ):
            raise ValueError("retry_after_seconds must be a non-negative integer")

        def apply(current):
            state = current if isinstance(current, dict) else {}
            item = {**self.DEFAULT_STATE, **state.get(source_id, {})}
            interval = item.get("target_interval_seconds")
            if type(interval) is not int or interval < 1:
                raise ValueError(f"source {source_id!r} has no valid configured interval")
            item.update({
                "last_cursor": cursor if cursor is not None else item.get("last_cursor"),
                "continuation": continuation,
                "github_search_page": 1,
                "github_search_since": None,
                "github_search_until": None,
                "github_search_max_updated_at": None,
                "github_search_pending_windows": [],
                "last_success_at": timestamp,
                "next_due_at": (datetime.fromisoformat(timestamp) + timedelta(seconds=interval)).isoformat(),
                "etag": etag if etag is not None else item.get("etag"),
                "last_modified": last_modified if last_modified is not None else item.get("last_modified"),
                "last_poll_status": status_code,
                "last_request_count": request_count,
                "last_task_id": task_id or item.get("active_task_id") or item.get("last_task_id"),
                "active_task_id": None,
                "last_error": None,
                "consecutive_failures": 0,
                "retry_after": (
                    datetime.fromisoformat(timestamp)
                    + timedelta(seconds=max(interval, retry_after_seconds))
                ).isoformat() if retry_after_seconds is not None else None,
                "updated_at": timestamp,
            })
            state[source_id] = item
            return state

        return self._mutate(apply)[source_id]

    def record_failure(self, source_id, error, retry_after_seconds=None, now=None,
                       base_backoff_seconds=30, max_backoff_seconds=1800,
                       task_id=None):
        if not isinstance(error, str) or not error.strip():
            raise ValueError("error must be a non-empty string")
        if type(base_backoff_seconds) is not int or base_backoff_seconds < 1:
            raise ValueError("base_backoff_seconds must be positive")
        if type(max_backoff_seconds) is not int or max_backoff_seconds < base_backoff_seconds:
            raise ValueError("max_backoff_seconds must be >= base_backoff_seconds")
        if retry_after_seconds is not None and (
            type(retry_after_seconds) not in (int, float) or retry_after_seconds < 0
        ):
            raise ValueError("retry_after_seconds must be non-negative")
        timestamp = self._iso(now or self.clock())

        def apply(current):
            state = current if isinstance(current, dict) else {}
            item = {**self.DEFAULT_STATE, **state.get(source_id, {})}
            failures = item.get("consecutive_failures", 0) + 1
            backoff = min(base_backoff_seconds * (2 ** (failures - 1)), max_backoff_seconds)
            delay = max(backoff, retry_after_seconds or 0)
            item.update({
                "last_error": error[:1000],
                "last_task_id": task_id or item.get("active_task_id") or item.get("last_task_id"),
                "active_task_id": None,
                "consecutive_failures": failures,
                "retry_after": (datetime.fromisoformat(timestamp) + timedelta(seconds=delay)).isoformat(),
                "updated_at": timestamp,
            })
            state[source_id] = item
            return state

        return self._mutate(apply)[source_id]


    def record_pagination_progress(
        self, source_id, next_page, scan_since, scan_until,
        max_updated_at_epoch=None, pending_windows=None, task_id=None, now=None,
        incomplete_retry=False,
    ):
        """Persist one Search API page/window and its bounded continuation."""
        if type(next_page) is not int or next_page < 1 or next_page > 10:
            raise ValueError("next_page must be between 1 and 10")
        if not isinstance(scan_since, str) or not scan_since:
            raise ValueError("scan_since is required")
        if not isinstance(scan_until, str) or not scan_until:
            raise ValueError("scan_until is required")
        if max_updated_at_epoch is not None and (
            type(max_updated_at_epoch) is not int or max_updated_at_epoch < 0
        ):
            raise ValueError("max_updated_at_epoch must be a non-negative integer")
        if pending_windows is not None and not isinstance(pending_windows, list):
            raise ValueError("pending_windows must be a list")
        timestamp = self._iso(now or self.clock())

        def apply(current):
            state = current if isinstance(current, dict) else {}
            item = {**self.DEFAULT_STATE, **state.get(source_id, {})}
            interval = item.get("target_interval_seconds")
            if type(interval) is not int or interval < 1:
                raise ValueError(f"source {source_id!r} has no valid configured interval")
            attempts = (
                int(item.get("github_search_incomplete_attempts") or 0) + 1
                if incomplete_retry else 0
            )
            retry_delay = min(interval * (2 ** (attempts - 1)), 900) if attempts else 0
            item.update({
                "github_search_page": next_page,
                "github_search_since": scan_since,
                "github_search_until": scan_until,
                "github_search_max_updated_at": max(
                    item.get("github_search_max_updated_at") or 0,
                    max_updated_at_epoch or 0,
                ) or None,
                "github_search_pending_windows": (
                    pending_windows if pending_windows is not None
                    else item.get("github_search_pending_windows", [])
                ),
                "github_search_incomplete_attempts": attempts,
                "last_success_at": timestamp,
                "next_due_at": (
                    datetime.fromisoformat(timestamp) + timedelta(seconds=interval)
                ).isoformat(),
                "retry_after": (
                    datetime.fromisoformat(timestamp) + timedelta(seconds=retry_delay)
                ).isoformat() if attempts else None,
                "last_poll_status": 200,
                "last_request_count": 1,
                "last_task_id": task_id or item.get("active_task_id") or item.get("last_task_id"),
                "active_task_id": None,
                "last_error": None,
                "consecutive_failures": 0,
                "updated_at": timestamp,
            })
            state[source_id] = item
            return state
        return self._mutate(apply)[source_id]

    def record_not_modified(self, source_id, now=None):
        """Record a conditional GET 304 without moving the incremental cursor."""
        return self.record_success(
            source_id, cursor=None, now=now, status_code=304, request_count=1
        )

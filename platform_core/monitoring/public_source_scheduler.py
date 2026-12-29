"""Persistent, bounded polling schedule state for configured public sources."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path


class PublicSourceScheduler:
    STATE_PREFIX = "public_sources:scheduler:"

    def __init__(self, storage, config, clock=None):
        if storage is None or not all(callable(getattr(storage, name, None)) for name in ("get", "set")):
            raise TypeError("storage must implement get and set")
        if not isinstance(config, dict) or not isinstance(config.get("sources"), list):
            raise ValueError("config must contain a sources list")
        self.storage = storage
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.sources = {}
        for item in config["sources"]:
            if not isinstance(item, dict) or not item.get("id"):
                raise ValueError("each source requires an id")
            source_id = str(item["id"])
            if source_id in self.sources:
                raise ValueError(f"duplicate source id: {source_id}")
            interval = item.get("target_interval_seconds")
            if type(interval) is not int or interval < 1:
                raise ValueError(f"invalid interval for {source_id}")
            self.sources[source_id] = deepcopy(item)

    @classmethod
    def from_file(cls, storage, path="config/public_sources.json", clock=None):
        config = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls(storage=storage, config=config, clock=clock)

    def _key(self, source_id):
        return f"{self.STATE_PREFIX}{source_id}"

    def _update_state(self, source_id, updater):
        key = self._key(source_id)
        fenced_update = getattr(self.storage, "fenced_atomic_update_current", None)
        if callable(fenced_update):
            return fenced_update(key, updater)
        atomic_update = getattr(self.storage, "atomic_update", None)
        if callable(atomic_update):
            return atomic_update(key, updater)
        # Simple in-memory stores are used only by isolated unit tests.
        updated = updater(self.storage.get(key))
        self.storage.set(key, updated)
        return updated

    @staticmethod
    def _parse_time(value):
        if not value:
            return None
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("scheduler timestamps must include a timezone")
        return parsed.astimezone(timezone.utc)

    def get_state(self, source_id):
        if source_id not in self.sources:
            raise KeyError(source_id)
        state = self.storage.get(self._key(source_id))
        return state if isinstance(state, dict) else {}

    def due_sources(self, now=None):
        now = now or self.clock()
        if now.tzinfo is None:
            raise ValueError("now must be timezone-aware")
        now = now.astimezone(timezone.utc)
        due = []
        for source_id, config in self.sources.items():
            if config.get("enabled") is not True:
                continue
            state = self.get_state(source_id)
            if state.get("pending_task_id"):
                continue
            next_poll = self._parse_time(state.get("next_poll_at"))
            if next_poll is None or next_poll <= now:
                due.append(deepcopy(config))
        return due

    def mark_dispatched(self, source_id, task_id):
        if source_id not in self.sources:
            raise KeyError(source_id)
        if not isinstance(task_id, str) or not task_id.strip():
            raise ValueError("task_id is required")

        def update(current):
            state = deepcopy(current) if isinstance(current, dict) else {}
            if state.get("pending_task_id"):
                raise RuntimeError(f"source already has pending task: {source_id}")
            state["pending_task_id"] = task_id
            return state
        return deepcopy(self._update_state(source_id, update))

    def clear_dispatch(self, source_id, task_id):
        if source_id not in self.sources:
            raise KeyError(source_id)

        def update(current):
            state = deepcopy(current) if isinstance(current, dict) else {}
            if state.get("pending_task_id") != task_id:
                raise RuntimeError("task does not own the source dispatch")
            state.pop("pending_task_id", None)
            return state
        return deepcopy(self._update_state(source_id, update))

    def record_poll_result(self, source_id, result, now=None):
        if source_id not in self.sources:
            raise KeyError(source_id)
        if not isinstance(result, dict):
            raise TypeError("result must be a dictionary")
        now = now or self.clock()
        if now.tzinfo is None:
            raise ValueError("now must be timezone-aware")
        now = now.astimezone(timezone.utc)
        config = self.sources[source_id]
        backoff = result.get("backoff_seconds", 0)
        if type(backoff) is not int or backoff < 0:
            backoff = 0
        interval = max(config["target_interval_seconds"], backoff)
        status = str(result.get("poll_status") or ("RATE_LIMITED" if backoff else "SUCCESS"))

        def update(current):
            state = deepcopy(current) if isinstance(current, dict) else {}
            state.update({
                "source_id": source_id,
                "last_poll_at": now.isoformat(),
                "next_poll_at": (now + timedelta(seconds=interval)).isoformat(),
                "last_status": status,
                "last_request_count": max(0, int(result.get("request_count", 0) or 0)),
                "backoff_seconds": backoff,
            })
            for field in (
                "cursor", "next_cursor", "since", "fromdate", "created_at_i", "max_created_at_i",
                "max_updated_at_epoch", "max_creation_date", "last_status_id",
                "etag", "last_modified", "last_event_id",
            ):
                if field in result and result[field] is not None:
                    state[field] = result[field]
            return state
        return deepcopy(self._update_state(source_id, update))

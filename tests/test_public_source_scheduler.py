from datetime import datetime, timezone
import json

import pytest

from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler


class MemoryKV:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value):
        self.data[key] = value
        return True


def sample_config():
    return {
        "sources": [
            {"id": "fast", "enabled": True, "target_interval_seconds": 60},
            {"id": "slow", "enabled": True, "target_interval_seconds": 300},
            {"id": "off", "enabled": False, "target_interval_seconds": 60},
        ]
    }


def test_all_enabled_sources_are_initially_due_and_disabled_source_is_skipped():
    scheduler = PublicSourceScheduler(MemoryKV(), sample_config())
    due = scheduler.due_sources(datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc))
    assert [item["id"] for item in due] == ["fast", "slow"]


def test_poll_result_persists_cursor_and_schedules_next_poll():
    storage = MemoryKV()
    scheduler = PublicSourceScheduler(storage, sample_config())
    now = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)

    state = scheduler.record_poll_result(
        "fast",
        {"request_count": 1, "max_updated_at_epoch": 1234, "etag": '"v1"'},
        now,
    )

    assert state["max_updated_at_epoch"] == 1234
    assert state["etag"] == '"v1"'
    assert state["last_request_count"] == 1
    assert state["next_poll_at"] == "2026-12-29T12:01:00+00:00"
    assert scheduler.due_sources(now) == [
        {"id": "slow", "enabled": True, "target_interval_seconds": 300}
    ]


def test_provider_backoff_extends_next_poll_without_losing_cursor():
    storage = MemoryKV()
    scheduler = PublicSourceScheduler(storage, sample_config())
    now = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)
    scheduler.record_poll_result("fast", {"cursor": "abc"}, now)
    state = scheduler.record_poll_result(
        "fast", {"poll_status": "RATE_LIMITED", "backoff_seconds": 600}, now
    )
    assert state["cursor"] == "abc"
    assert state["backoff_seconds"] == 600
    assert state["next_poll_at"] == "2026-12-29T12:10:00+00:00"


def test_naive_timestamp_is_rejected():
    scheduler = PublicSourceScheduler(MemoryKV(), sample_config())
    with pytest.raises(ValueError, match="timezone-aware"):
        scheduler.due_sources(datetime(2026, 12, 29, 12, 0))



def test_pending_dispatch_prevents_duplicate_due_source_and_can_be_released():
    storage = MemoryKV()
    scheduler = PublicSourceScheduler(storage, sample_config())
    now = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)

    scheduler.mark_dispatched("fast", "task-001")
    assert "fast" not in [item["id"] for item in scheduler.due_sources(now)]

    with pytest.raises(RuntimeError, match="already has pending task"):
        scheduler.mark_dispatched("fast", "task-002")

    scheduler.clear_dispatch("fast", "task-001")
    assert "fast" in [item["id"] for item in scheduler.due_sources(now)]


def test_only_matching_task_can_clear_pending_dispatch():
    scheduler = PublicSourceScheduler(MemoryKV(), sample_config())
    scheduler.mark_dispatched("fast", "task-001")
    with pytest.raises(RuntimeError, match="does not own"):
        scheduler.clear_dispatch("fast", "task-999")

from datetime import datetime, timezone

import pytest

from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.memory_storage import InMemoryStorage


def fixed_clock():
    return datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def test_register_sources_preserves_existing_cursor_and_state():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])
    scheduler.record_success("hn", cursor=123, now=fixed_clock())
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 120}])

    state = scheduler.get("hn")
    assert state["last_cursor"] == 123
    assert state["last_success_at"] == "2026-12-18T12:00:00+00:00"
    assert state["target_interval_seconds"] == 120


def test_due_sources_respects_next_due_and_enabled_flag():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([
        {"id": "hn", "enabled": True, "target_interval_seconds": 60},
        {"id": "disabled", "enabled": False, "target_interval_seconds": 60},
    ])
    scheduler.record_success("hn", cursor=1, now=fixed_clock())

    assert scheduler.due_sources(fixed_clock()) == []
    later = datetime(2026, 12, 18, 12, 1, tzinfo=timezone.utc)
    assert scheduler.due_sources(later) == ["hn"]


def test_success_persists_cursor_and_schedules_next_poll():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])

    state = scheduler.record_success("hn", cursor="50733215", now=fixed_clock())

    assert state["last_cursor"] == "50733215"
    assert state["next_due_at"] == "2026-12-18T12:01:00+00:00"
    assert state["consecutive_failures"] == 0
    assert state["last_error"] is None


def test_failure_uses_exponential_backoff_and_retry_after_floor():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])

    first = scheduler.record_failure("hn", "HTTP 503", now=fixed_clock())
    assert first["consecutive_failures"] == 1
    assert first["retry_after"] == "2026-12-18T12:00:30+00:00"

    second = scheduler.record_failure(
        "hn", "HTTP 429", retry_after_seconds=120, now=fixed_clock()
    )
    assert second["consecutive_failures"] == 2
    assert second["retry_after"] == "2026-12-18T12:02:00+00:00"
    assert scheduler.due_sources(fixed_clock()) == []


def test_success_clears_failure_and_retry_state():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])
    scheduler.record_failure("hn", "temporary error", now=fixed_clock())

    state = scheduler.record_success("hn", cursor=88, now=fixed_clock())
    assert state["last_error"] is None
    assert state["retry_after"] is None
    assert state["consecutive_failures"] == 0


def test_production_scheduler_requires_fenced_atomic_storage():
    class UnsafeStorage:
        def get(self, key):
            return None

        def atomic_update(self, key, updater):
            return updater(None)

    with pytest.raises(RuntimeError, match="server-enforced runner fencing"):
        PublicSourceSchedulerState(
            UnsafeStorage(), fencing_context=("runner-a", 1), clock=fixed_clock
        )


def test_invalid_source_interval_is_rejected():
    scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
    with pytest.raises(ValueError, match="positive interval"):
        scheduler.register_sources([{"id": "hn", "target_interval_seconds": 0}])



def test_conditional_request_headers_are_persisted_and_reused():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])

    scheduler.record_success(
        "hn", cursor=100, now=fixed_clock(),
        etag='"abc123"', last_modified="Thu, 18 Dec 2026 12:00:00 GMT",
    )
    assert scheduler.request_headers("hn") == {
        "If-None-Match": '"abc123"',
        "If-Modified-Since": "Thu, 18 Dec 2026 12:00:00 GMT",
    }


def test_not_modified_response_keeps_cursor_and_schedules_next_poll():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage, clock=fixed_clock)
    scheduler.register_sources([{"id": "hn", "enabled": True, "target_interval_seconds": 60}])
    scheduler.record_success("hn", cursor=123, now=fixed_clock())

    state = scheduler.record_not_modified("hn", now=fixed_clock())
    assert state["last_cursor"] == 123
    assert state["last_poll_status"] == 304
    assert state["last_request_count"] == 1
    assert state["next_due_at"] == "2026-12-18T12:01:00+00:00"



def test_source_request_policies_are_bounded_and_avoid_keyword_fanout():
    import json
    from pathlib import Path

    config = json.loads(Path("config/public_sources.json").read_text(encoding="utf-8"))
    policies = {source["id"]: source["request_policy"] for source in config["sources"]}

    assert set(policies) == {
        "github_issues", "stack_exchange", "hacker_news",
        "discourse", "devto", "lemmy", "mastodon",
    }
    for source_id in (
        "github_issues", "stack_exchange", "hacker_news",
        "discourse", "devto", "lemmy",
    ):
        assert policies[source_id]["max_requests_per_poll"] == 1
        assert policies[source_id]["max_pages_per_poll"] == 1

    assert policies["mastodon"]["max_requests_per_poll"] == 0
    assert "one streaming connection" in policies["mastodon"]["notes"]
    assert "Do not issue one request per keyword" in policies["hacker_news"]["notes"]


def test_added_sources_advance_cursor_from_legacy_max_creation_date():
    from scripts.run_runner_session import _record_source_task_outcomes

    for source_id in ("discourse", "devto", "lemmy"):
        scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
        scheduler.register_sources([
            {"id": source_id, "enabled": True, "target_interval_seconds": 300}
        ])
        scheduler.record_task_scheduled(source_id, f"task-{source_id}")

        class TaskManager:
            def get_task(self, task_id):
                return {
                    "task_id": task_id,
                    "status": "SUCCESS",
                    "result": {
                        "source": source_id,
                        "saved": 1,
                        "max_creation_date": 1796212800,
                        "request_count": 1,
                        "backoff_seconds": 0,
                    },
                }

        _record_source_task_outcomes(scheduler, TaskManager(), now=fixed_clock())
        assert scheduler.get(source_id)["last_cursor"] == 1796212800


def test_mastodon_advances_cursor_from_status_id_not_creation_timestamp():
    from scripts.run_runner_session import _record_source_task_outcomes

    scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
    scheduler.register_sources([
        {"id": "mastodon", "enabled": True, "target_interval_seconds": 60}
    ])
    scheduler.record_task_scheduled("mastodon", "task-mastodon")

    class TaskManager:
        def get_task(self, task_id):
            return {
                "task_id": task_id,
                "status": "SUCCESS",
                "result": {
                    "source": "mastodon",
                    "saved": 1,
                    "max_creation_date": 1796212800,
                    "max_status_id": "114567890123456789",
                    "request_count": 1,
                },
            }

    _record_source_task_outcomes(scheduler, TaskManager(), now=fixed_clock())
    assert scheduler.get("mastodon")["last_cursor"] == "114567890123456789"


def test_all_sources_persist_provider_rate_limit_backoff_without_advancing_cursor():
    from scripts.run_runner_session import _record_source_task_outcomes

    for source_id in (
        "github_issues", "stack_exchange", "hacker_news",
        "discourse", "devto", "lemmy", "mastodon",
    ):
        scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
        scheduler.register_sources([
            {"id": source_id, "enabled": True, "target_interval_seconds": 60}
        ])
        scheduler.record_task_scheduled(source_id, f"rate-{source_id}")

        class TaskManager:
            def get_task(self, task_id):
                return {
                    "task_id": task_id,
                    "status": "SUCCESS",
                    "result": {
                        "poll_status": "RATE_LIMITED",
                        "http_status": 429,
                        "backoff_seconds": 120,
                        "max_creation_date": 999,
                    },
                }

        _record_source_task_outcomes(scheduler, TaskManager(), now=fixed_clock())
        state = scheduler.get(source_id)
        assert state["last_cursor"] is None
        assert state["consecutive_failures"] == 1
        assert state["retry_after"] == "2026-12-18T12:02:00+00:00"


def test_mastodon_stream_fallback_mode_is_passed_to_worker():
    from scripts.run_runner_session import _schedule_due_source_tasks

    scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
    scheduler.register_sources([
        {"id": "mastodon", "enabled": True, "target_interval_seconds": 60}
    ])

    class TaskManager:
        def __init__(self):
            self.tasks = {}

        def create_task(self, task_type, payload, priority, idempotency_key):
            task = {
                "task_id": "mastodon-task",
                "task_type": task_type,
                "payload": payload,
                "status": "PENDING",
            }
            self.tasks[task["task_id"]] = task
            return task

        def get_task(self, task_id):
            return self.tasks.get(task_id)

    manager = TaskManager()
    source = {
        "id": "mastodon",
        "worker_id": "mastodon_collector",
        "mode": "stream_with_poll_fallback",
        "max_items_per_poll": 20,
    }
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"mastodon_collector"}, now=fixed_clock()
    )

    assert scheduled == [("mastodon", "mastodon-task")]
    assert manager.tasks["mastodon-task"]["payload"]["data"]["mode"] == "stream"



def test_discourse_continuation_is_persisted_and_reused_by_next_scheduled_task():
    from scripts.run_runner_session import (
        _record_source_task_outcomes, _schedule_due_source_tasks,
    )

    scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
    scheduler.register_sources([
        {"id": "discourse", "enabled": True, "target_interval_seconds": 300}
    ])
    scheduler.record_task_scheduled("discourse", "discourse-first")

    class CompletedTaskManager:
        def get_task(self, task_id):
            return {
                "task_id": task_id,
                "status": "SUCCESS",
                "result": {
                    "max_creation_date": 1798718400,
                    "next_page_url": "https://meta.discourse.org/latest?page=2",
                    "request_count": 1,
                },
            }

    _record_source_task_outcomes(
        scheduler, CompletedTaskManager(), now=fixed_clock()
    )
    state = scheduler.get("discourse")
    assert state["last_cursor"] == 1798718400
    assert state["continuation"] == "https://meta.discourse.org/latest?page=2"

    later = datetime(2026, 12, 18, 12, 5, tzinfo=timezone.utc)

    class PendingTaskManager:
        def __init__(self):
            self.tasks = {}

        def create_task(self, task_type, payload, priority, idempotency_key):
            task = {
                "task_id": "discourse-second",
                "task_type": task_type,
                "payload": payload,
                "status": "PENDING",
            }
            self.tasks[task["task_id"]] = task
            return task

        def get_task(self, task_id):
            return self.tasks.get(task_id)

    manager = PendingTaskManager()
    source = {
        "id": "discourse",
        "worker_id": "discourse_collector",
        "mode": "poll",
        "max_items_per_poll": 30,
        "overlap_window_seconds": 120,
    }
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"discourse_collector"}, now=later
    )
    assert scheduled == [("discourse", "discourse-second")]
    data = manager.tasks["discourse-second"]["payload"]["data"]
    assert data["continuation_url"] == "https://meta.discourse.org/latest?page=2"
    assert data["cursor_floor"] == 1798718400

def test_lemmy_continuation_is_persisted_and_reused_by_next_scheduled_task():
    from scripts.run_runner_session import (
        _record_source_task_outcomes, _schedule_due_source_tasks,
    )

    scheduler = PublicSourceSchedulerState(InMemoryStorage(), clock=fixed_clock)
    scheduler.register_sources([
        {"id": "lemmy", "enabled": True, "target_interval_seconds": 300}
    ])
    scheduler.record_task_scheduled("lemmy", "lemmy-first")

    class CompletedTaskManager:
        def get_task(self, task_id):
            return {
                "task_id": task_id,
                "status": "SUCCESS",
                "result": {
                    "max_creation_date": 1798718400,
                    "next_page_cursor": "opaque-next-page-cursor",
                    "request_count": 1,
                },
            }

    _record_source_task_outcomes(
        scheduler, CompletedTaskManager(), now=fixed_clock()
    )
    state = scheduler.get("lemmy")
    assert state["last_cursor"] == 1798718400
    assert state["continuation"] == "opaque-next-page-cursor"

    later = datetime(2026, 12, 18, 12, 5, tzinfo=timezone.utc)

    class PendingTaskManager:
        def __init__(self):
            self.tasks = {}

        def create_task(self, task_type, payload, priority, idempotency_key):
            task = {
                "task_id": "lemmy-second",
                "task_type": task_type,
                "payload": payload,
                "status": "PENDING",
            }
            self.tasks[task["task_id"]] = task
            return task

        def get_task(self, task_id):
            return self.tasks.get(task_id)

    manager = PendingTaskManager()
    source = {
        "id": "lemmy",
        "worker_id": "lemmy_collector",
        "mode": "poll",
        "max_items_per_poll": 30,
        "overlap_window_seconds": 120,
    }
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"lemmy_collector"}, now=later
    )
    assert scheduled == [("lemmy", "lemmy-second")]
    data = manager.tasks["lemmy-second"]["payload"]["data"]
    assert data["page_cursor"] == "opaque-next-page-cursor"
    assert data["cursor_floor"] == 1798718400


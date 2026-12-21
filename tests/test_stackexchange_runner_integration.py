"""Runner scheduler integration tests for the Stack Exchange collector."""
from datetime import datetime, timedelta, timezone

from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.memory_storage import InMemoryStorage
from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks


class FakeTaskManager:
    def __init__(self):
        self.tasks = {}

    def create_task(self, task_type, payload, priority, idempotency_key):
        task_id = f"task-{len(self.tasks) + 1}"
        task = {
            "task_id": task_id,
            "task_type": task_type,
            "payload": payload,
            "status": "PENDING",
            "idempotency_key": idempotency_key,
        }
        self.tasks[task_id] = task
        return task

    def get_task(self, task_id):
        return self.tasks.get(task_id)


def test_stackexchange_runner_schedules_one_bounded_request_and_honors_provider_backoff():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = FakeTaskManager()
    source = {
        "id": "stack_exchange",
        "worker_id": "stackexchange_collector",
        "enabled": True,
        "target_interval_seconds": 120,
        "max_items_per_poll": 30,
        "site": "stackoverflow",
        "query": "automation workflow",
        "tags": ["automation", "workflow"],
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)

    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"stackexchange_collector"}, now=now
    )
    assert len(scheduled) == 1
    task_id = scheduled[0][1]
    payload = manager.get_task(task_id)["payload"]["data"]
    assert payload == {
        "limit": 30,
        "site": "stackoverflow",
        "query": "automation workflow",
        "tags": ["automation", "workflow"],
    }

    manager.tasks[task_id]["status"] = "SUCCESS"
    manager.tasks[task_id]["result"] = {
        "source": "stack_exchange",
        "saved": 3,
        "max_creation_date": int(now.timestamp()) - 60,
        "backoff_seconds": 300,
        "quota_remaining": 9000,
        "request_count": 1,
    }
    completed_at = now + timedelta(seconds=1)
    _record_source_task_outcomes(scheduler, manager, now=completed_at)
    state = scheduler.get("stack_exchange")
    assert state["last_cursor"] == int(now.timestamp()) - 60
    assert state["last_request_count"] == 1
    assert state["retry_after"] == (completed_at + timedelta(seconds=300)).isoformat()
    assert scheduler.due_sources(completed_at + timedelta(seconds=299)) == []
    assert scheduler.due_sources(completed_at + timedelta(seconds=300)) == ["stack_exchange"]


def test_stackexchange_rate_limited_poll_persists_failure_and_provider_retry_delay():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = FakeTaskManager()
    source = {
        "id": "stack_exchange",
        "worker_id": "stackexchange_collector",
        "enabled": True,
        "target_interval_seconds": 120,
        "max_items_per_poll": 30,
        "site": "stackoverflow",
        "query": "automation workflow",
        "tags": [],
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"stackexchange_collector"}, now=now
    )
    task_id = scheduled[0][1]
    manager.tasks[task_id]["status"] = "SUCCESS"
    manager.tasks[task_id]["result"] = {
        "source": "stack_exchange",
        "saved": 0,
        "request_count": 1,
        "poll_status": "RATE_LIMITED",
        "http_status": 429,
        "backoff_seconds": 300,
    }

    completed_at = now + timedelta(seconds=1)
    _record_source_task_outcomes(scheduler, manager, now=completed_at)
    state = scheduler.get("stack_exchange")
    assert state["last_success_at"] is None
    assert state["consecutive_failures"] == 1
    assert state["last_error"] == "Stack Exchange API rate limited the poll (HTTP 429)"
    assert state["retry_after"] == (completed_at + timedelta(seconds=300)).isoformat()
    assert scheduler.due_sources(completed_at + timedelta(seconds=299)) == []
    assert scheduler.due_sources(completed_at + timedelta(seconds=300)) == ["stack_exchange"]


def test_shared_scheduler_never_queues_two_source_requests_concurrently():
    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = FakeTaskManager()
    sources = [
        {
            "id": "github_issues",
            "worker_id": "github_issues_collector",
            "enabled": True,
            "target_interval_seconds": 60,
            "max_items_per_poll": 20,
            "query": "automation",
            "overlap_window_seconds": 120,
        },
        {
            "id": "stack_exchange",
            "worker_id": "stackexchange_collector",
            "enabled": True,
            "target_interval_seconds": 120,
            "max_items_per_poll": 30,
            "site": "stackoverflow",
            "query": "automation workflow",
            "tags": [],
            "overlap_window_seconds": 120,
        },
    ]
    scheduler.register_sources(sources)
    registered = {"github_issues_collector", "stackexchange_collector"}
    now = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)

    first = _schedule_due_source_tasks(scheduler, manager, sources, registered, now=now)
    assert len(first) == 1
    assert first[0][0] == "github_issues"
    assert len(manager.tasks) == 1

    # A second scheduler cycle cannot queue Stack Exchange while the first
    # source task remains pending.
    second = _schedule_due_source_tasks(
        scheduler, manager, sources, registered, now=now + timedelta(seconds=1)
    )
    assert second == []
    assert len(manager.tasks) == 1

    first_task_id = first[0][1]
    manager.tasks[first_task_id]["status"] = "SUCCESS"
    manager.tasks[first_task_id]["result"] = {
        "source": "github_issues",
        "saved": 1,
        "max_updated_at_epoch": int(now.timestamp()),
        "request_count": 1,
        "page": 1,
        "scan_since": "2026-12-19T10:00:00Z",
        "scan_until": "2026-12-20T10:00:00Z",
        "total_count": 1,
        "incomplete_results": False,
    }
    _record_source_task_outcomes(
        scheduler, manager, now=now + timedelta(seconds=2)
    )

    # Once the previous task is reconciled, exactly one next source may queue.
    third = _schedule_due_source_tasks(
        scheduler, manager, sources, registered, now=now + timedelta(seconds=3)
    )
    assert len(third) == 1
    assert third[0][0] == "stack_exchange"
    assert len(manager.tasks) == 2

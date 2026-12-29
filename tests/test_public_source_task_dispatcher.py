from datetime import datetime, timezone

from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler
from platform_core.monitoring.public_source_task_dispatcher import PublicSourceTaskDispatcher


class MemoryKV:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value):
        self.data[key] = value
        return True


class MemoryTaskManager:
    def __init__(self):
        self.tasks = {}
        self.counter = 0

    def create_task(self, task_type, payload=None, priority=5):
        self.counter += 1
        task_id = f"task-{self.counter}"
        task = {
            "task_id": task_id,
            "task_type": task_type,
            "payload": payload or {},
            "priority": priority,
            "status": "PENDING",
        }
        self.tasks[task_id] = task
        return task

    def list_tasks(self):
        return list(self.tasks.values())


def config():
    return {"sources": [
        {"id": "github", "enabled": True, "worker_id": "github_worker",
         "target_interval_seconds": 60},
        {"id": "hn", "enabled": True, "worker_id": "hn_worker",
         "target_interval_seconds": 60},
    ]}


def test_dispatch_due_creates_one_task_per_source_and_persists_pending_id():
    scheduler = PublicSourceScheduler(MemoryKV(), config())
    tasks = MemoryTaskManager()
    dispatcher = PublicSourceTaskDispatcher(scheduler, tasks)
    now = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)

    result = dispatcher.dispatch_due(now=now)

    assert [item["source_id"] for item in result] == ["github", "hn"]
    assert len(tasks.list_tasks()) == 2
    assert scheduler.get_state("github")["pending_task_id"] == result[0]["task_id"]
    assert scheduler.get_state("hn")["pending_task_id"] == result[1]["task_id"]
    assert scheduler.due_sources(now=now) == []


def test_dispatch_recovers_crash_after_task_creation_before_pending_marker():
    scheduler = PublicSourceScheduler(MemoryKV(), config())
    tasks = MemoryTaskManager()
    orphan = tasks.create_task(
        "github_worker",
        {"worker_id": "github_worker", "data": {"public_source_id": "github"}},
    )
    dispatcher = PublicSourceTaskDispatcher(scheduler, tasks)

    result = dispatcher.dispatch_due(
        max_sources=1,
        now=datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc),
    )

    assert result[0]["task_id"] == orphan["task_id"]
    assert len(tasks.list_tasks()) == 1
    assert scheduler.get_state("github")["pending_task_id"] == orphan["task_id"]


def test_reconcile_clears_terminal_pending_task():
    scheduler = PublicSourceScheduler(MemoryKV(), config())
    tasks = MemoryTaskManager()
    task = tasks.create_task(
        "github_worker",
        {"worker_id": "github_worker", "data": {"public_source_id": "github"}},
    )
    scheduler.mark_dispatched("github", task["task_id"])
    tasks.tasks[task["task_id"]]["status"] = "SUCCESS"

    result = PublicSourceTaskDispatcher(scheduler, tasks).reconcile_pending()

    assert result == [{"source_id": "github", "task_id": task["task_id"], "action": "cleared"}]
    assert "pending_task_id" not in scheduler.get_state("github")

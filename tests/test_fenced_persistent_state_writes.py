from datetime import datetime, timezone

import pytest

from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager


class FencedMemoryStorage:
    def __init__(self):
        self.data = {}
        self.owner = None
        self.token = None
        self.active_token = 4

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value):
        self.data[key] = value

    def set_monitoring_fencing_context(self, owner, token):
        self.owner, self.token = owner, token

    def fenced_atomic_update_current(self, key, updater):
        if self.owner is None:
            raise RuntimeError("Persistent state writes require an active runner fencing context")
        if self.token != self.active_token:
            raise RuntimeError("Fenced storage update was rejected")
        current = self.data.get(key)
        self.data[key] = updater(current)
        return self.data[key]


def source_config():
    return {"sources": [
        {"id": "github", "enabled": True, "worker_id": "github_worker",
         "target_interval_seconds": 60},
    ]}


def test_scheduler_state_write_requires_current_fencing_context():
    storage = FencedMemoryStorage()
    scheduler = PublicSourceScheduler(storage, source_config())
    with pytest.raises(RuntimeError, match="fencing context"):
        scheduler.mark_dispatched("github", "task-1")

    storage.set_monitoring_fencing_context("runner-a", 4)
    state = scheduler.mark_dispatched("github", "task-1")
    assert state["pending_task_id"] == "task-1"


def test_scheduler_rejects_stale_fencing_token():
    storage = FencedMemoryStorage()
    storage.set_monitoring_fencing_context("old-runner", 3)
    scheduler = PublicSourceScheduler(storage, source_config())
    with pytest.raises(RuntimeError, match="rejected"):
        scheduler.record_poll_result(
            "github", {"cursor": "cursor-2"},
            datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc),
        )
    assert storage.get(scheduler._key("github")) is None


def test_persistent_task_creation_and_status_require_current_fence():
    storage = FencedMemoryStorage()
    manager = PersistentTaskManager(storage)
    with pytest.raises(RuntimeError, match="fencing context"):
        manager.create_task("github_worker")

    storage.set_monitoring_fencing_context("runner-a", 4)
    task = manager.create_task("github_worker")
    assert manager.get_task(task["task_id"])["status"] == "PENDING"

    storage.token = 3
    with pytest.raises(RuntimeError, match="rejected"):
        manager.update_status(task["task_id"], "RUNNING")
    assert manager.get_task(task["task_id"])["status"] == "PENDING"


def test_task_lifecycle_transition_uses_fenced_storage():
    storage = FencedMemoryStorage()
    manager = PersistentTaskManager(storage)
    storage.set_monitoring_fencing_context("runner-a", 4)
    task = manager.create_task("github_worker")
    lifecycle = TaskLifecycleManager(manager)

    running = lifecycle.mark_running(task["task_id"])
    assert running["status"] == "RUNNING"

    storage.token = 3
    with pytest.raises(RuntimeError, match="rejected"):
        lifecycle.mark_success(task["task_id"])
    assert manager.get_task(task["task_id"])["status"] == "RUNNING"

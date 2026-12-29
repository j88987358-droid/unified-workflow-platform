from datetime import datetime, timezone

import pytest

from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.recovery_controller import RecoveryController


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


def test_retry_metadata_update_uses_current_fencing_context():
    storage = FencedMemoryStorage()
    storage.set_monitoring_fencing_context("runner-a", 4)
    manager = PersistentTaskManager(storage)
    task = manager.create_task("github_worker")
    lifecycle = TaskLifecycleManager(manager)
    lifecycle.mark_running(task["task_id"])
    lifecycle.mark_failed(task["task_id"])
    retry = RetryController(manager, base_delay_seconds=1)
    updated = retry.handle_failure(task["task_id"], error="temporary")
    assert updated["status"] == "RETRY"
    assert updated["last_error"] == "temporary"
    assert updated["backoff_seconds"] == 1


def test_recovery_event_write_requires_current_fencing_context():
    storage = FencedMemoryStorage()
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    retry = RetryController(manager)
    recovery = RecoveryController(manager, lifecycle, retry)

    with pytest.raises(RuntimeError, match="fencing context"):
        recovery._record_event("task-1", "RECOVERY_STARTED")

    storage.set_monitoring_fencing_context("runner-a", 4)
    recovery._record_event("task-1", "RECOVERY_STARTED")
    assert len(recovery.get_recovery_history("task-1")) == 1

    storage.token = 3
    with pytest.raises(RuntimeError, match="rejected"):
        recovery._record_event("task-2", "RECOVERY_STARTED")
    assert len(recovery.get_recovery_history()) == 1

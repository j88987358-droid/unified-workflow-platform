import pytest

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from scripts import run_recovery_watchdog as watchdog


def _make_stale_running_task(storage):
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    task = manager.create_task("example.worker")
    lifecycle.mark_running(task["task_id"])
    data = storage.get(manager.STORAGE_KEY)
    data["tasks"][task["task_id"]]["started_at"] = "2020-01-01T00:00:00+00:00"
    data["tasks"][task["task_id"]]["updated_at"] = "2020-01-01T00:00:00+00:00"
    storage.set(manager.STORAGE_KEY, data)
    return task["task_id"]


def test_watchdog_recovers_stale_task_and_dispatches_only_after_global_unlock(monkeypatch):
    storage = InMemoryStorage()
    task_id = _make_stale_running_task(storage)
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")
    dispatch_observations = []

    def dispatch():
        with pytest.raises(RuntimeError, match="not held"):
            lease_manager.check()
        dispatch_observations.append("unlocked")
        return "queued"

    monkeypatch.setenv("UWP_RECOVERY_STALE_AFTER_SECONDS", "60")
    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=dispatch,
    )

    assert result["skipped"] is False
    assert result["recovered_count"] == 1
    assert result["task_status_counts"]["retry"] == 1
    assert result["successor_requested"] is True
    assert result["dispatch_output"] == "queued"
    assert dispatch_observations == ["unlocked"]
    assert PersistentTaskManager(storage).get_task(task_id)["status"] == "RETRY"


def test_watchdog_does_not_dispatch_when_queue_is_empty():
    storage = InMemoryStorage()
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=lambda: pytest.fail("empty queue must not dispatch"),
    )

    assert result["recovered_count"] == 0
    assert result["successor_requested"] is False
    assert result["dispatch_output"] is None


def test_watchdog_skips_when_another_runner_holds_global_lease():
    storage = InMemoryStorage()
    active_runner = RunnerLeaseManager(storage, owner="active-runner")
    active_runner.acquire()
    try:
        result = watchdog.run_watchdog(
            storage=storage,
            lease_manager_factory=lambda: RunnerLeaseManager(
                storage, owner="watchdog-owner"
            ),
            dispatch=lambda: pytest.fail("must not dispatch while runner is active"),
        )
        assert result == {
            "skipped": True,
            "reason": "runner_lease_held",
            "recovered_count": 0,
            "successor_requested": False,
        }
    finally:
        active_runner.release()



def test_watchdog_does_not_dispatch_for_running_task_with_active_task_lease():
    storage = InMemoryStorage()
    task_id = _make_stale_running_task(storage)
    storage.lease_start(task_id, owner="external-owner", lease_seconds=600)
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=lambda: pytest.fail("active task lease must not trigger successor"),
    )

    assert result["recovered_count"] == 0
    assert result["task_status_counts"]["running"] == 1
    assert result["successor_requested"] is False
    assert storage.lease_inspect(task_id)["active"] is True


def test_watchdog_rejects_non_positive_stale_threshold(monkeypatch):
    monkeypatch.setenv("UWP_RECOVERY_STALE_AFTER_SECONDS", "0")
    with pytest.raises(ValueError, match="must be positive"):
        watchdog.run_watchdog(storage=InMemoryStorage())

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



def test_watchdog_dry_run_is_read_only_and_never_dispatches(monkeypatch):
    from datetime import datetime, timezone

    storage = InMemoryStorage()
    task_id = _make_stale_running_task(storage)
    before_tasks = storage.get(PersistentTaskManager.STORAGE_KEY)
    before_events = storage.get("task_queue:recovery_events")
    monkeypatch.setenv("UWP_RECOVERY_STALE_AFTER_SECONDS", "60")

    report = watchdog.run_watchdog_dry_run(
        storage=storage,
        now=datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc),
    )

    assert report["mode"] == "dry_run"
    assert report["read_only"] is True
    assert report["stale_recovery_candidates"] == 1
    assert report["successor_requested"] is False
    assert report["mutations_performed"] is False
    assert storage.get(PersistentTaskManager.STORAGE_KEY) == before_tasks
    assert storage.get("task_queue:recovery_events") == before_events
    assert PersistentTaskManager(storage).get_task(task_id)["status"] == "RUNNING"


def test_watchdog_dry_run_fails_closed_when_lease_inspection_fails():
    from datetime import datetime, timezone

    class LeaseInspectionFailureStorage(InMemoryStorage):
        def lease_inspect(self, task_id):
            raise RuntimeError("simulated lease backend outage")

    storage = LeaseInspectionFailureStorage()
    _make_stale_running_task(storage)

    report = watchdog.run_watchdog_dry_run(
        storage=storage,
        now=datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc),
    )

    assert report["stale_recovery_candidates"] == 0
    assert report["active_or_unverified_running_leases"] == 1
    assert report["successor_requested"] is False
    assert report["mutations_performed"] is False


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


def test_watchdog_dispatches_pending_session_handoff_when_task_creation_never_started():
    storage = InMemoryStorage()
    storage.set("runner_session:state", {
        "status": "HANDOFF_PENDING",
        "queue_pending": True,
        "checkpoint": None,
    })
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")
    events = []

    def dispatch():
        with pytest.raises(RuntimeError, match="not held"):
            lease_manager.check()
        events.append("dispatch")
        return "queued"

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=dispatch,
    )

    assert result["successor_requested"] is True
    assert result["dispatch_output"] == "queued"
    assert events == ["dispatch"]


def test_watchdog_does_not_use_session_handoff_when_running_task_remains():
    storage = InMemoryStorage()
    _make_stale_running_task(storage)
    storage.set("runner_session:state", {
        "status": "HANDOFF_PENDING",
        "queue_pending": True,
    })
    # Keep the task lease active so recovery must leave the RUNNING task alone.
    task_manager = PersistentTaskManager(storage)
    task_id = task_manager.list_tasks(status="RUNNING")[0]["task_id"]
    storage.lease_start(task_id, owner="external-owner", lease_seconds=600)
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=lambda: pytest.fail("active running task must suppress session fallback"),
    )

    assert result["task_status_counts"]["running"] == 1
    assert result["successor_requested"] is False


def test_watchdog_ignores_non_pending_session_states_for_empty_queue():
    storage = InMemoryStorage()
    storage.set("runner_session:state", {
        "status": "COMPLETED",
        "queue_pending": True,
    })
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=lambda: pytest.fail("completed session must not dispatch"),
    )

    assert result["successor_requested"] is False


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


class FencedInMemoryStorage(InMemoryStorage):
    def __init__(self):
        super().__init__()
        self.fenced_calls = []

    def fenced_atomic_update(self, key, updater, owner, fencing_token):
        lease = self.runner_lease_check(owner, fencing_token)
        if lease.get("valid") is not True:
            raise RuntimeError("RUNNER_FENCING_REJECTED")
        self.fenced_calls.append((owner, fencing_token, key))
        return self.atomic_update(key, updater)


def test_watchdog_binds_recovery_mutations_to_global_runner_fence(monkeypatch):
    storage = FencedInMemoryStorage()
    task_id = _make_stale_running_task(storage)
    lease_manager = RunnerLeaseManager(storage, owner="watchdog-owner")
    monkeypatch.setenv("UWP_RECOVERY_STALE_AFTER_SECONDS", "60")

    result = watchdog.run_watchdog(
        storage=storage,
        lease_manager_factory=lambda: lease_manager,
        dispatch=lambda: "queued",
    )

    assert result["recovered_count"] == 1
    assert PersistentTaskManager(storage).get_task(task_id)["status"] == "RETRY"
    assert storage.fenced_calls
    assert all(
        owner == "watchdog-owner" and fencing_token == 1
        for owner, fencing_token, _key in storage.fenced_calls
    )


def test_watchdog_main_defaults_to_read_only_dry_run(monkeypatch):
    called = []
    expected = {
        "mode": "dry_run",
        "read_only": True,
        "stale_recovery_candidates": 2,
    }
    monkeypatch.delenv("UWP_RECOVERY_MODE", raising=False)
    monkeypatch.delenv("UWP_RECOVERY_APPROVED", raising=False)
    monkeypatch.setattr(watchdog, "run_watchdog_dry_run", lambda: called.append("dry_run") or expected)
    monkeypatch.setattr(watchdog, "run_watchdog", lambda: pytest.fail("mutating recovery must not run"))
    assert watchdog.main() == expected
    assert called == ["dry_run"]


def test_watchdog_main_blocks_recovery_without_explicit_approval(monkeypatch):
    monkeypatch.setenv("UWP_RECOVERY_MODE", "recover")
    monkeypatch.setenv("UWP_RECOVERY_APPROVED", "false")
    monkeypatch.setattr(watchdog, "run_watchdog", lambda: pytest.fail("approval gate must block recovery"))
    with pytest.raises(RuntimeError, match="Mutating recovery is disabled"):
        watchdog.main()


def test_watchdog_main_runs_recovery_only_after_explicit_approval(monkeypatch):
    expected = {
        "skipped": False,
        "recovered_count": 1,
        "successor_requested": True,
    }
    monkeypatch.setenv("UWP_RECOVERY_MODE", "recover")
    monkeypatch.setenv("UWP_RECOVERY_APPROVED", "true")
    calls = []
    monkeypatch.setattr(watchdog, "run_watchdog", lambda: calls.append("recover") or expected)
    monkeypatch.setattr(watchdog, "run_watchdog_dry_run", lambda: pytest.fail("dry-run path not expected"))
    assert watchdog.main() == expected
    assert calls == ["recover"]



def test_watchdog_never_dispatches_if_global_lease_release_is_unconfirmed():
    storage = InMemoryStorage()
    events = []

    class ReleaseFailureLeaseManager:
        def acquire(self):
            events.append("acquire")

        def check(self):
            events.append("check")

        def release(self):
            events.append("release")
            raise RuntimeError("global lease release unconfirmed")

    def dispatch():
        events.append("dispatch")
        return "queued"

    with pytest.raises(RuntimeError, match="global lease release unconfirmed"):
        watchdog.run_watchdog(
            storage=storage,
            lease_manager_factory=ReleaseFailureLeaseManager,
            dispatch=dispatch,
        )

    assert events == ["acquire", "check", "release"]

def test_watchdog_backend_unavailable_fails_closed_without_successor_dispatch(monkeypatch):
    monkeypatch.setenv("UWP_RECOVERY_MODE", "recover")
    monkeypatch.setenv("UWP_RECOVERY_APPROVED", "true")
    dispatch_calls = []

    def unavailable_storage():
        raise RuntimeError("simulated Apps Script backend outage")

    monkeypatch.setattr(watchdog, "_build_storage", unavailable_storage)
    monkeypatch.setattr(
        watchdog,
        "_dispatch_successor",
        lambda: dispatch_calls.append("dispatch"),
    )

    with pytest.raises(RuntimeError, match="simulated Apps Script backend outage"):
        watchdog.main()

    assert dispatch_calls == []

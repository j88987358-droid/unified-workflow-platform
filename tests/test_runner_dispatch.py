import subprocess

import pytest

import scripts.run_runner_session as runner_session
from scripts.run_runner_session import _dispatch_successor


def test_successor_dispatch_retries_then_succeeds(monkeypatch):
    monkeypatch.setenv("UWP_RUNNER_WORKFLOW", "phase-a-runner-session.yml")
    monkeypatch.setenv("UWP_RUNNER_REF", "work/p1-global-fencing-enforcement")
    outcomes = [
        subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="temporary API error"),
        subprocess.CompletedProcess(args=[], returncode=0, stdout="https://github.com/example/run/1\n", stderr=""),
    ]
    calls = []
    delays = []

    def fake_run(command, **kwargs):
        calls.append((command, kwargs))
        return outcomes.pop(0)

    result = _dispatch_successor(run=fake_run, sleep=delays.append)

    assert result == "https://github.com/example/run/1"
    assert len(calls) == 2
    assert delays == [1]
    assert calls[0][0] == [
        "gh", "workflow", "run", "phase-a-runner-session.yml",
        "--ref", "work/p1-global-fencing-enforcement", "-f", "reason=handoff",
    ]


def test_successor_dispatch_retries_os_errors(monkeypatch):
    monkeypatch.delenv("UWP_RUNNER_WORKFLOW", raising=False)
    monkeypatch.delenv("UWP_RUNNER_REF", raising=False)
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        if len(calls) == 1:
            raise OSError("temporary executable error")
        return subprocess.CompletedProcess(args=command, returncode=0, stdout="queued", stderr="")

    assert _dispatch_successor(run=fake_run, sleep=lambda _: None) == "queued"
    assert len(calls) == 2


def test_successor_dispatch_failure_preserves_recovery_message():
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(args=command, returncode=1, stdout="", stderr="GitHub unavailable")

    with pytest.raises(RuntimeError, match="queue remains persisted for recovery") as error:
        _dispatch_successor(run=fake_run, sleep=lambda _: None, max_attempts=3)

    assert len(calls) == 3
    assert "GitHub unavailable" in str(error.value)


def test_successor_dispatch_rejects_zero_attempts():
    with pytest.raises(ValueError, match="at least 1"):
        _dispatch_successor(max_attempts=0)


class FakeTaskManager:
    def __init__(self, pending):
        self.pending = pending

    def list_tasks(self, status):
        return [{"task_id": "pending-task"}] if status == "PENDING" and self.pending else []


class FakeSessionManager:
    def get_state(self):
        return {
            "generation": 1,
            "status": "RUNNING",
            "checkpoint": {"cycle": 1},
            "updated_at": "test",
            "queue_pending": False,
        }


class FakeRuntime:
    def __init__(self, pending, events):
        self.task_manager = FakeTaskManager(pending)
        self.task_storage = object()
        self.session_manager = FakeSessionManager()
        self.events = events

    @classmethod
    def from_environment(cls):
        return cls(pending=True, events=[])

    def initialize(self):
        self.events.append("initialize")

    def _require_runner_lease(self):
        self.events.append("lease_check")

    def run_once(self):
        self.events.append("run_once")
        return {"handoff_required": True, "execution_results": {}}

    def shutdown(self):
        self.events.append("shutdown")


class FakeRegistrar:
    def __init__(self, runtime):
        self.runtime = runtime
        self.approvals = {"approved_worker_ids": ["demo"]}

    def register_all(self, context):
        assert context["storage"] is self.runtime.task_storage
        return {
            "plugins": {},
            "workers": {"demo": object()},
            "plugin_count": 0,
            "worker_count": 1,
            "error_count": 0,
            "errors": [],
        }


def test_run_session_dispatches_only_after_shutdown_when_queue_pending(monkeypatch):
    events = []
    runtime = FakeRuntime(pending=True, events=events)
    monkeypatch.setattr(runner_session.ArchitectureRuntime, "from_environment", lambda: runtime)
    monkeypatch.setattr(runner_session, "AutomaticRegistrar", FakeRegistrar)
    monkeypatch.setattr(runner_session, "_ensure_collector_tasks", lambda *args: [])
    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        lambda: events.append("dispatch") or "queued",
    )

    result = runner_session.run_session()

    assert result == {"successor_requested": True, "dispatch_output": "queued"}
    assert events == ["initialize", "lease_check", "run_once", "shutdown", "dispatch"]


def test_run_session_does_not_dispatch_when_queue_is_empty(monkeypatch):
    events = []
    runtime = FakeRuntime(pending=False, events=events)
    monkeypatch.setattr(runner_session.ArchitectureRuntime, "from_environment", lambda: runtime)
    monkeypatch.setattr(runner_session, "AutomaticRegistrar", FakeRegistrar)
    monkeypatch.setattr(runner_session, "_ensure_collector_tasks", lambda *args: [])
    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        lambda: pytest.fail("must not dispatch with an empty queue"),
    )

    result = runner_session.run_session()

    assert result == {"successor_requested": False, "dispatch_output": None}
    assert events == ["initialize", "lease_check", "run_once", "shutdown"]



def test_task_status_counts_are_aggregated_without_reading_payloads():
    class TaskManager:
        def list_tasks(self, status=None):
            tasks = {
                "PENDING": [{"payload": {"secret": "do-not-print"}}],
                "SUCCESS": [{}, {}],
                "FAILED": [{}],
            }
            return tasks.get(status, [])

    assert runner_session._task_status_counts(TaskManager()) == {
        "pending": 1,
        "running": 0,
        "success": 2,
        "failed": 1,
        "retry": 0,
        "dead_letter": 0,
    }


def test_execution_summary_reports_counts_and_saved_totals(capsys):
    runner_session._log_execution_summary({
        "execution_results": {
            "pending_results": [
                {"status": "SUCCESS", "result": {"saved": 12, "markdown_url_inputs": 5, "normalized_url_outputs": 5}},
                {"status": "RETRY", "result": {"saved": 0, "markdown_url_inputs": 1, "normalized_url_outputs": 0}},
            ],
            "retry_results": [
                {"status": "SUCCESS", "result": {"saved": 3, "markdown_url_inputs": 2, "normalized_url_outputs": 2}},
            ],
        }
    })

    output = capsys.readouterr().out
    assert "runner_pending_results_count=2" in output
    assert "'SUCCESS': 1" in output
    assert "source_records_saved=12" in output
    assert "markdown_url_inputs=6" in output
    assert "normalized_url_outputs=5" in output
    assert "runner_retry_results_count=1" in output
    assert "source_records_saved=3" in output
    assert "markdown_url_inputs=2" in output
    assert "normalized_url_outputs=2" in output
    assert "payload" not in output


class InitializationFailureRuntime:
    def __init__(self, shutdown_error=None):
        self.session_manager = None
        self.shutdown_error = shutdown_error
        self.shutdown_called = False

    @classmethod
    def from_environment(cls):
        return cls()

    def initialize(self):
        raise RuntimeError("global runner lease is already held")

    def shutdown(self):
        self.shutdown_called = True
        if self.shutdown_error:
            raise self.shutdown_error


def test_run_session_preserves_initialization_error_when_session_never_started(monkeypatch):
    runtime = InitializationFailureRuntime()
    monkeypatch.setattr(
        runner_session.ArchitectureRuntime,
        "from_environment",
        lambda: runtime,
    )

    with pytest.raises(RuntimeError, match="global runner lease is already held"):
        runner_session.run_session()

    assert runtime.shutdown_called is True


def test_run_session_does_not_mask_initialization_error_if_shutdown_also_fails(monkeypatch, capsys):
    runtime = InitializationFailureRuntime(
        shutdown_error=RuntimeError("cleanup failed")
    )
    monkeypatch.setattr(
        runner_session.ArchitectureRuntime,
        "from_environment",
        lambda: runtime,
    )

    with pytest.raises(RuntimeError, match="global runner lease is already held"):
        runner_session.run_session()

    assert runtime.shutdown_called is True
    output = capsys.readouterr().err
    assert "runner_shutdown_failed_during_error=RuntimeError" in output
    assert "cleanup failed" not in output


def test_pending_work_does_not_chain_successor_for_active_running_lease():
    class LeaseAwareTaskManager:
        def list_tasks(self, status):
            if status == "RUNNING":
                return [{"task_id": "active-task"}]
            return []

    class LeaseStorage:
        def lease_inspect(self, task_id):
            assert task_id == "active-task"
            return {"success": True, "active": True}

    assert runner_session._pending_work(
        LeaseAwareTaskManager(), LeaseStorage()
    ) is False


def test_pending_work_recovers_running_task_when_lease_is_confirmed_inactive():
    class LeaseAwareTaskManager:
        def list_tasks(self, status):
            if status == "RUNNING":
                return [{"task_id": "orphaned-task"}]
            return []

    class LeaseStorage:
        def lease_inspect(self, task_id):
            assert task_id == "orphaned-task"
            return {"success": True, "active": False}

    assert runner_session._pending_work(
        LeaseAwareTaskManager(), LeaseStorage()
    ) is True


def test_pending_work_fails_closed_when_running_lease_cannot_be_verified():
    class LeaseAwareTaskManager:
        def list_tasks(self, status):
            if status == "RUNNING":
                return [{"task_id": "unknown-task"}]
            return []

    class LeaseStorage:
        def lease_inspect(self, task_id):
            raise RuntimeError("lease backend unavailable")

    assert runner_session._pending_work(
        LeaseAwareTaskManager(), LeaseStorage()
    ) is False


def test_pending_work_always_recognizes_pending_or_retry_tasks():
    class LeaseAwareTaskManager:
        def list_tasks(self, status):
            if status == "RETRY":
                return [{"task_id": "retry-task"}]
            if status == "RUNNING":
                return [{"task_id": "active-task"}]
            return []

    class LeaseStorage:
        def lease_inspect(self, task_id):
            raise RuntimeError("must not inspect when retry work exists")

    assert runner_session._pending_work(
        LeaseAwareTaskManager(), LeaseStorage()
    ) is True



def test_run_session_does_not_dispatch_successor_when_shutdown_fails(monkeypatch):
    events = []
    runtime = FakeRuntime(pending=True, events=events)

    def fail_shutdown():
        events.append("shutdown")
        raise RuntimeError("worker cleanup incomplete")

    runtime.shutdown = fail_shutdown
    monkeypatch.setattr(
        runner_session.ArchitectureRuntime, "from_environment", lambda: runtime
    )
    monkeypatch.setattr(runner_session, "AutomaticRegistrar", FakeRegistrar)
    monkeypatch.setattr(runner_session, "_ensure_collector_tasks", lambda *args: [])
    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        lambda: pytest.fail("must not dispatch after incomplete shutdown"),
    )

    with pytest.raises(RuntimeError, match="worker cleanup incomplete"):
        runner_session.run_session()

    assert events == ["initialize", "lease_check", "run_once", "shutdown"]



def test_real_runtime_handoff_releases_lease_and_successor_restores_checkpoint(monkeypatch):
    """Exercise the handoff boundary with two runtimes sharing durable storage."""
    from platform_core.execution.runner_session_manager import RunnerSessionManager
    from platform_core.runtime import ArchitectureRuntime
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager

    storage = InMemoryStorage()
    task = PersistentTaskManager(storage).create_task(
        task_type="demo",
        payload={"worker_id": "demo"},
    )
    first_runtime = ArchitectureRuntime(storage=storage)
    successor_runtime = ArchitectureRuntime(storage=storage)
    runtimes = iter((first_runtime, successor_runtime))

    monkeypatch.setattr(
        runner_session.ArchitectureRuntime,
        "from_environment",
        lambda: next(runtimes),
    )
    monkeypatch.setattr(runner_session, "AutomaticRegistrar", FakeRegistrar)
    monkeypatch.setattr(runner_session, "_ensure_collector_tasks", lambda *args: [])

    def checkpoint_and_handoff(runtime, max_tasks=100):
        runtime._require_runner_lease()
        runtime.session_manager.checkpoint(
            runtime.runner_lease_manager.owner,
            {"last_task_id": task["task_id"], "cursor": "after-task-42"},
        )
        return {
            "recovery_results": [],
            "execution_results": {},
            "handoff_required": True,
        }

    monkeypatch.setattr(ArchitectureRuntime, "run_once", checkpoint_and_handoff)

    dispatch_observations = {}

    def start_successor_after_dispatch():
        # run_session must have completed shutdown and released the first
        # runtime's global lease before a successor can acquire it.
        persisted = first_runtime.session_manager.get_state()
        assert persisted["status"] == "HANDOFF_PENDING"
        assert persisted["queue_pending"] is True
        assert first_runtime.runner_lease_manager is None

        successor_runtime.initialize()
        resumed = successor_runtime.session_manager.get_state()
        dispatch_observations["generation"] = resumed["generation"]
        dispatch_observations["checkpoint"] = resumed["checkpoint"]
        dispatch_observations["owner"] = resumed["owner"]
        successor_runtime.shutdown()
        return "successor-initialized"

    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        start_successor_after_dispatch,
    )

    result = runner_session.run_session()

    assert result == {
        "successor_requested": True,
        "dispatch_output": "successor-initialized",
    }
    assert dispatch_observations == {
        "generation": 2,
        "checkpoint": {
            "last_task_id": task["task_id"],
            "cursor": "after-task-42",
        },
        "owner": successor_runtime.runner_lease_manager.owner
        if successor_runtime.runner_lease_manager is not None
        else storage.get("runner_session:state")["owner"],
    }
    final_state = RunnerSessionManager(storage).get_state()
    assert final_state["generation"] == 2
    assert final_state["checkpoint"]["last_task_id"] == task["task_id"]
    assert final_state["status"] == "HANDOFF_PENDING"



def test_runtime_network_crash_preserves_pending_task_and_releases_runner_lease(monkeypatch):
    """A failed run keeps durable work recoverable and never dispatches early."""
    from platform_core.runtime import ArchitectureRuntime
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager

    storage = InMemoryStorage()
    task_manager = PersistentTaskManager(storage)
    task = task_manager.create_task("demo", payload={"worker_id": "demo"})
    runtime = ArchitectureRuntime(storage=storage)

    monkeypatch.setattr(
        runner_session.ArchitectureRuntime,
        "from_environment",
        lambda: runtime,
    )
    monkeypatch.setattr(runner_session, "AutomaticRegistrar", FakeRegistrar)
    monkeypatch.setattr(runner_session, "_ensure_collector_tasks", lambda *args: [])
    monkeypatch.setattr(
        ArchitectureRuntime,
        "run_once",
        lambda self, max_tasks=100: (_ for _ in ()).throw(
            OSError("simulated storage/network interruption")
        ),
    )
    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        lambda: pytest.fail("a failed session must not dispatch its successor"),
    )

    with pytest.raises(OSError, match="simulated storage/network interruption"):
        runner_session.run_session()

    persisted_task = PersistentTaskManager(storage).get_task(task["task_id"])
    session = runtime.session_manager.get_state()
    global_lease = storage.get("__global_runner_lease__")

    assert persisted_task["status"] == "PENDING"
    assert session["status"] == "HANDOFF_PENDING"
    assert session["queue_pending"] is True
    assert global_lease["owner"] == ""
    assert global_lease["expires_at"] == 0
    assert runtime.runner_lease_manager is None


def test_active_global_runner_lease_blocks_second_session_after_stale_runner(monkeypatch):
    """A replacement cannot start while the previous runner's lease is active."""
    from platform_core.runtime import ArchitectureRuntime
    from platform_core.storage.memory_storage import InMemoryStorage

    storage = InMemoryStorage()
    stale_runner = ArchitectureRuntime(storage=storage)
    stale_runner.initialize()
    stale_owner = stale_runner.runner_lease_manager.owner
    stale_token = stale_runner.runner_lease_manager.fencing_token

    replacement = ArchitectureRuntime(storage=storage)
    monkeypatch.setattr(
        runner_session.ArchitectureRuntime,
        "from_environment",
        lambda: replacement,
    )
    monkeypatch.setattr(
        runner_session,
        "_dispatch_successor",
        lambda: pytest.fail("must not dispatch while stale runner lease is active"),
    )

    with pytest.raises(RuntimeError, match="Another runner currently holds"):
        runner_session.run_session()

    lease_check = storage.runner_lease_check(stale_owner, stale_token)
    assert lease_check["valid"] is True
    assert replacement.session_manager is None
    # Simulate the old process finally completing its cleanup after the
    # replacement was correctly denied.
    stale_runner.shutdown()
    assert storage.runner_lease_check(stale_owner, stale_token)["valid"] is False



def test_due_source_scheduler_creates_one_task_and_persists_active_link():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from scripts.run_runner_session import _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    task_manager = PersistentTaskManager(storage)
    source = {
        "id": "hacker_news",
        "worker_id": "hackernews_collector",
        "target_interval_seconds": 60,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)

    first = _schedule_due_source_tasks(
        scheduler, task_manager, [source], {"hackernews_collector"}, now=now
    )
    second = _schedule_due_source_tasks(
        scheduler, task_manager, [source], {"hackernews_collector"}, now=now
    )

    assert len(first) == 1
    assert second == []
    task = task_manager.get_task(first[0][1])
    assert task["payload"]["data"]["query"] == "automation"
    assert task["payload"]["data"]["limit"] == 100
    assert scheduler.get("hacker_news")["active_task_id"] == first[0][1]


def test_due_source_scheduler_restores_incremental_cursor_with_overlap():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from scripts.run_runner_session import _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    task_manager = PersistentTaskManager(storage)
    source = {
        "id": "hacker_news",
        "worker_id": "hackernews_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    first_time = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    scheduler.record_success("hacker_news", cursor=1000, now=first_time)
    next_time = datetime(2026, 12, 18, 12, 1, tzinfo=timezone.utc)

    scheduled = _schedule_due_source_tasks(
        scheduler, task_manager, [source], {"hackernews_collector"}, now=next_time
    )

    task = task_manager.get_task(scheduled[0][1])
    assert task["payload"]["data"]["after"] == 880


def test_successful_hackernews_task_persists_cursor_and_releases_active_task():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {
        "id": "hacker_news",
        "worker_id": "hackernews_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"hackernews_collector"}, now=now
    )
    task_id = scheduled[0][1]

    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "source": "hackernews",
        "saved": 2,
        "max_created_at_i": 1797600000,
        "request_count": 1,
    }})

    _record_source_task_outcomes(scheduler, manager, now=now)

    state = scheduler.get("hacker_news")
    assert state["last_cursor"] == 1797600000
    assert state["last_task_id"] == task_id
    assert state["active_task_id"] is None
    assert state["last_request_count"] == 1
    assert state["next_due_at"] == "2026-12-18T12:01:00+00:00"
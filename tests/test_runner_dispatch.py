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

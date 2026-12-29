import threading

import pytest

from platform_core.execution.execution_engine import ExecutionEngine
from platform_core.execution.global_runner_lease_manager import GlobalRunnerLeaseManager


class SharedStorage:
    def __init__(self):
        self.lock = threading.Lock()
        self.owner = None
        self.token = 0

    def runner_lease_acquire(self, owner, lease_seconds=180):
        with self.lock:
            if self.owner is not None:
                return {"acquired": False}
            self.token += 1
            self.owner = owner
            return {"acquired": True, "fencing_token": self.token}

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        with self.lock:
            valid = self.owner == owner and self.token == fencing_token
            return {"renewed": valid, "valid": valid}

    def runner_lease_check(self, owner, fencing_token):
        with self.lock:
            return {"valid": self.owner == owner and self.token == fencing_token}

    def runner_lease_release(self, owner, fencing_token):
        with self.lock:
            released = self.owner == owner and self.token == fencing_token
            if released:
                self.owner = None
            return {"released": released}


class EmptyTasks:
    def get_next_pending_task(self):
        return None

    def get_task(self, task_id):
        return None


class NoRetries:
    def process_due_retries(self):
        return []


def make_engine(storage, owner):
    return ExecutionEngine(
        task_manager=EmptyTasks(),
        lifecycle_manager=object(),
        retry_controller=NoRetries(),
        worker_manager=object(),
        global_runner_lease_factory=lambda: GlobalRunnerLeaseManager(
            storage, owner=owner
        ),
    )


def test_run_once_holds_one_global_lease_across_pending_and_retry_batches():
    storage = SharedStorage()
    engine = make_engine(storage, "batch-runner")
    result = engine.run_once()
    assert result == {"pending_results": [], "retry_results": []}
    assert storage.owner is None
    assert storage.token == 1


def test_pending_and_retry_entrypoints_each_require_global_lease():
    storage = SharedStorage()
    engine = make_engine(storage, "direct-runner")
    assert engine.process_pending_tasks() == []
    assert storage.owner is None
    first_token = storage.token
    assert engine.process_due_retries() == []
    assert storage.owner is None
    assert storage.token == first_token + 1


def test_second_execution_engine_is_rejected_while_first_batch_holds_lease():
    storage = SharedStorage()
    first = make_engine(storage, "runner-one")
    second = make_engine(storage, "runner-two")

    entered = threading.Event()
    release = threading.Event()
    errors = []

    def hold_lease():
        try:
            with first._global_runner_scope():
                entered.set()
                assert release.wait(timeout=3)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=hold_lease)
    thread.start()
    assert entered.wait(timeout=3)
    try:
        with pytest.raises(RuntimeError, match="already held"):
            second.process_pending_tasks()
    finally:
        release.set()
        thread.join(timeout=3)

    assert not thread.is_alive()
    assert errors == []
    assert storage.owner is None

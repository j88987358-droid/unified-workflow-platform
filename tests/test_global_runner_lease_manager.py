import threading

import pytest

from platform_core.execution.global_runner_lease_manager import GlobalRunnerLeaseManager


class SharedLeaseStorage:
    def __init__(self):
        self.lock = threading.Lock()
        self.owner = None
        self.token = 0
        self.context = None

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
            valid = self.owner == owner and self.token == fencing_token
            if valid:
                self.owner = None
            return {"released": valid}

    def set_monitoring_fencing_context(self, owner, token):
        self.context = (owner, token)

    def clear_monitoring_fencing_context(self):
        self.context = None


def test_two_runners_cannot_acquire_global_lease_for_different_tasks():
    storage = SharedLeaseStorage()
    first = GlobalRunnerLeaseManager(storage, owner="runner-A")
    second = GlobalRunnerLeaseManager(storage, owner="runner-B")

    first.start()
    try:
        with pytest.raises(RuntimeError, match="already held"):
            second.start()
        assert first.check() is True
        assert storage.context == ("runner-A", first.fencing_token)
    finally:
        first.release()

    second.start()
    try:
        assert second.check() is True
        assert second.fencing_token > 1
    finally:
        second.release()


def test_stale_runner_cannot_check_or_release_successor_lease():
    storage = SharedLeaseStorage()
    first = GlobalRunnerLeaseManager(storage, owner="old-runner")
    first.start()
    old_token = first.fencing_token
    first.stop()

    # Simulate expiry/recovery by removing the old lease before successor acquire.
    storage.runner_lease_release("old-runner", old_token)
    successor = GlobalRunnerLeaseManager(storage, owner="successor")
    successor.start()
    try:
        assert storage.runner_lease_check("old-runner", old_token)["valid"] is False
        assert storage.runner_lease_release("old-runner", old_token)["released"] is False
        assert successor.check() is True
    finally:
        successor.release()


def test_release_attempts_server_release_when_heartbeat_stop_raises(monkeypatch):
    storage = SharedLeaseStorage()
    manager = GlobalRunnerLeaseManager(storage, owner="runner-stop-error")
    manager.start()

    def fail_stop():
        raise RuntimeError("heartbeat thread did not stop")

    monkeypatch.setattr(manager, "stop", fail_stop)
    with pytest.raises(RuntimeError, match="heartbeat thread did not stop"):
        manager.release()

    assert storage.owner is None
    assert storage.context is None


def test_start_releases_lease_when_fencing_context_setup_fails():
    storage = SharedLeaseStorage()

    def fail_context(owner, token):
        raise RuntimeError("cannot set fence context")

    storage.set_monitoring_fencing_context = fail_context
    manager = GlobalRunnerLeaseManager(storage, owner="runner-context-error")

    with pytest.raises(RuntimeError, match="cannot set fence context"):
        manager.start()

    assert storage.owner is None
    assert storage.context is None

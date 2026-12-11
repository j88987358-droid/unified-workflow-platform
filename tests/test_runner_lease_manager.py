import pytest

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager


def test_only_one_runner_can_hold_global_lease():
    storage = InMemoryStorage()
    first = RunnerLeaseManager(storage, owner="runner-one")
    second = RunnerLeaseManager(storage, owner="runner-two")

    first.acquire()
    try:
        with pytest.raises(RuntimeError, match="Another runner"):
            second.acquire()
        assert first.check() is True
    finally:
        first.release()

    acquired = second.acquire()
    try:
        assert acquired["acquired"] is True
        assert second.check() is True
    finally:
        second.release()


def test_fencing_token_increases_after_expired_or_released_lease():
    storage = InMemoryStorage()
    first = storage.runner_lease_acquire("one", lease_seconds=60)
    assert first["acquired"] is True
    assert storage.runner_lease_release("one", first["fencing_token"])["released"] is True

    second = storage.runner_lease_acquire("two", lease_seconds=60)
    assert second["acquired"] is True
    assert second["fencing_token"] > first["fencing_token"]


def test_fencing_context_exposes_only_a_current_global_lease():
    storage = InMemoryStorage()
    manager = RunnerLeaseManager(storage, owner="fenced-runner")
    manager.acquire()
    try:
        assert manager.fencing_context() == ("fenced-runner", manager.fencing_token)
    finally:
        manager.release()
    with pytest.raises(RuntimeError, match="not held"):
        manager.fencing_context()


def test_old_owner_cannot_release_new_lease():
    storage = InMemoryStorage()
    first = storage.runner_lease_acquire("one", lease_seconds=60)
    storage.runner_lease_release("one", first["fencing_token"])
    second = storage.runner_lease_acquire("two", lease_seconds=60)

    result = storage.runner_lease_release("one", first["fencing_token"])
    assert result["released"] is False
    assert storage.runner_lease_check("two", second["fencing_token"])["valid"] is True



def test_stale_global_fence_cannot_mutate_persistent_task_state():
    class FencedStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.current_owner = "runner-new"
            self.current_token = 2

        def fenced_atomic_update(self, key, updater, owner, fencing_token, max_retries=10):
            if owner != self.current_owner or fencing_token != self.current_token:
                raise RuntimeError("Fenced storage update was rejected")
            return self.atomic_update(key, updater)

    storage = FencedStorage()
    stale = PersistentTaskManager(storage)
    stale.set_fencing_context("runner-old", 1)
    with pytest.raises(RuntimeError, match="Fenced storage update was rejected"):
        stale.create_task("must-not-persist")

    current = PersistentTaskManager(storage)
    current.set_fencing_context("runner-new", 2)
    created = current.create_task("allowed")
    assert current.get_task(created["task_id"])["task_type"] == "allowed"
    assert len(current.list_tasks()) == 1


def test_runner_session_fence_rejects_stale_checkpoint_and_status_writes():
    from platform_core.execution.runner_session_manager import RunnerSessionManager

    class FencedStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.current_owner = "runner-new"
            self.current_token = 2

        def fenced_atomic_update(self, key, updater, owner, fencing_token, max_retries=10):
            if owner != self.current_owner or fencing_token != self.current_token:
                raise RuntimeError("Fenced storage update was rejected")
            return self.atomic_update(key, updater)

    storage = FencedStorage()
    stale = RunnerSessionManager(storage, fencing_context=("runner-old", 1))
    with pytest.raises(RuntimeError, match="Fenced storage update was rejected"):
        stale.start("old-run", "runner-old")



def test_runner_session_checkpoint_abort_and_finish_use_fenced_update():
    from platform_core.execution.runner_session_manager import RunnerSessionManager

    class FencedStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.current_owner = "runner-a"
            self.current_token = 7

        def fenced_atomic_update(self, key, updater, owner, fencing_token, max_retries=10):
            if owner != self.current_owner or fencing_token != self.current_token:
                raise RuntimeError("Fenced storage update was rejected")
            return self.atomic_update(key, updater)

    storage = FencedStorage()
    manager = RunnerSessionManager(storage, fencing_context=("runner-a", 7))
    manager.start("run-1", "runner-a")
    manager.checkpoint("runner-a", {"cursor": "next"})
    assert manager.get_state()["checkpoint"] == {"cursor": "next"}
    manager.finish("runner-a", queue_pending=True)
    assert manager.get_state()["status"] == "HANDOFF_PENDING"

    storage.current_token = 8
    with pytest.raises(RuntimeError, match="Fenced storage update was rejected"):
        manager.abort("runner-a", reason="stale-owner")



def test_checkpoint_delete_uses_global_fencing_context():
    from platform_core.persistence.checkpoint_manager import CheckpointManager

    class FencedStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.current_owner = "runner-new"
            self.current_token = 2

        def fenced_atomic_update(self, key, updater, owner, fencing_token, max_retries=10):
            if owner != self.current_owner or fencing_token != self.current_token:
                raise RuntimeError("Fenced storage update was rejected")
            return self.atomic_update(key, updater)

    storage = FencedStorage()
    manager = CheckpointManager(storage, fencing_context=("runner-old", 1))
    with pytest.raises(RuntimeError, match="Fenced storage update was rejected"):
        manager.delete("checkpoint-1")


@pytest.mark.parametrize("token", [True, False, 0, -1, "1", 1.0, None])
def test_runner_lease_rejects_non_positive_or_non_integer_fencing_tokens(token):
    class InvalidTokenStorage(InMemoryStorage):
        def runner_lease_acquire(self, owner, lease_seconds):
            return {"acquired": True, "owner": owner, "fencing_token": token}

    manager = RunnerLeaseManager(InvalidTokenStorage(), owner="invalid-token-runner")
    with pytest.raises(RuntimeError, match="invalid fencing token"):
        manager.acquire()

    assert manager._started is False
    assert manager._thread is None


def test_runner_lease_release_can_be_retried_after_storage_failure():
    class FlakyReleaseStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.release_attempts = 0

        def runner_lease_release(self, owner, fencing_token):
            self.release_attempts += 1
            if self.release_attempts == 1:
                raise RuntimeError("temporary storage failure")
            return super().runner_lease_release(owner, fencing_token)

    storage = FlakyReleaseStorage()
    manager = RunnerLeaseManager(storage, owner="retry-release-runner")
    manager.acquire()
    token = manager.fencing_token

    with pytest.raises(RuntimeError, match="temporary storage failure"):
        manager.release()

    assert manager._started is False
    assert manager.fencing_token == token
    assert manager.release()["released"] is True
    assert storage.release_attempts == 2
    assert manager.fencing_token is None


def test_runner_lease_accepts_positive_integer_fencing_token():
    class ValidTokenStorage(InMemoryStorage):
        def runner_lease_acquire(self, owner, lease_seconds):
            return {"acquired": True, "owner": owner, "fencing_token": 7}

        def runner_lease_release(self, owner, fencing_token):
            # This test isolates manager-side token validation; the fake
            # acquisition does not create a matching backend lease.
            return {"success": True, "released": True}

    manager = RunnerLeaseManager(ValidTokenStorage(), owner="valid-token-runner")
    acquired = manager.acquire()
    try:
        assert acquired["fencing_token"] == 7
        assert manager.fencing_token == 7
    finally:
        manager.release()

def test_invalid_acquired_fence_is_not_released_with_untrusted_token():
    class MalformedAcquireStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.release_calls = 0
            self.actual_token = None

        def runner_lease_acquire(self, owner, lease_seconds):
            result = super().runner_lease_acquire(owner, lease_seconds)
            self.actual_token = result["fencing_token"]
            result["fencing_token"] = True
            return result

        def runner_lease_release(self, owner, fencing_token):
            self.release_calls += 1
            return super().runner_lease_release(owner, fencing_token)

    storage = MalformedAcquireStorage()
    manager = RunnerLeaseManager(storage, owner="malformed-token-runner")

    with pytest.raises(RuntimeError, match="invalid fencing token"):
        manager.acquire()

    # Do not attempt release with an untrusted token: the backend requires
    # an exact owner + fence match. The lease remains bounded by its TTL.
    assert storage.release_calls == 0
    assert storage.runner_lease_check("malformed-token-runner", storage.actual_token)["valid"] is True
    assert manager._started is False
    assert manager._thread is None

def test_runner_lease_rejects_acquired_response_for_different_owner():
    class WrongOwnerStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.release_calls = 0
            self.heartbeat_calls = 0

        def runner_lease_acquire(self, owner, lease_seconds):
            return {
                "success": True,
                "acquired": True,
                "owner": "someone-else",
                "fencing_token": 11,
            }

        def runner_lease_release(self, owner, fencing_token):
            self.release_calls += 1
            return super().runner_lease_release(owner, fencing_token)

        def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
            self.heartbeat_calls += 1
            return super().runner_lease_heartbeat(owner, fencing_token, lease_seconds)

    storage = WrongOwnerStorage()
    manager = RunnerLeaseManager(storage, owner="expected-runner")

    with pytest.raises(RuntimeError, match="unexpected owner"):
        manager.acquire()

    assert manager._started is False
    assert manager._thread is None
    assert manager.fencing_token is None
    assert storage.release_calls == 0
    assert storage.heartbeat_calls == 0


@pytest.mark.parametrize("acquired", [1, "true", None])
def test_runner_lease_rejects_non_boolean_acquired_flag(acquired):
    class MalformedAcquireFlagStorage(InMemoryStorage):
        def runner_lease_acquire(self, owner, lease_seconds):
            return {
                "success": True,
                "acquired": acquired,
                "owner": owner,
                "fencing_token": 12,
            }

    manager = RunnerLeaseManager(
        MalformedAcquireFlagStorage(), owner="strict-acquired-runner"
    )

    with pytest.raises(RuntimeError, match="Another runner"):
        manager.acquire()

    assert manager._started is False
    assert manager._thread is None
    assert manager.fencing_token is None


def test_runner_lease_check_rejects_non_boolean_valid_response():
    class MalformedCheckStorage(InMemoryStorage):
        def runner_lease_check(self, owner, fencing_token):
            return {"success": True, "valid": "false"}

    storage = MalformedCheckStorage()
    manager = RunnerLeaseManager(storage, owner="strict-check-runner")
    manager.acquire()
    try:
        with pytest.raises(RuntimeError, match="no longer valid"):
            manager.check()
    finally:
        manager.release()


def test_runner_lease_heartbeat_rejects_non_boolean_valid_response():
    class MalformedHeartbeatStorage(InMemoryStorage):
        def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
            return {"success": True, "valid": "false"}

    class StopAfterHeartbeat:
        def __init__(self):
            self.wait_calls = 0
            self.stopped = False

        def wait(self, interval):
            self.wait_calls += 1
            return self.stopped or self.wait_calls > 1

        def set(self):
            self.stopped = True

    manager = RunnerLeaseManager(
        MalformedHeartbeatStorage(), owner="strict-heartbeat-runner"
    )
    manager.fencing_token = 1
    manager._stop = StopAfterHeartbeat()
    manager._heartbeat_loop()

    assert isinstance(manager._error, RuntimeError)
    assert "RUNNER_LEASE_HEARTBEAT_REJECTED" in str(manager._error)
    assert manager._stop.stopped is True


@pytest.mark.parametrize("release_response", [
    {"success": True, "released": False},
    {"success": True, "released": "true"},
    {"success": True},
    {"released": True},
])
def test_runner_lease_release_requires_explicit_confirmation_and_is_retryable(release_response):
    class UnconfirmedReleaseStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.release_attempts = 0

        def runner_lease_release(self, owner, fencing_token):
            self.release_attempts += 1
            if self.release_attempts == 1:
                return release_response
            return super().runner_lease_release(owner, fencing_token)

    storage = UnconfirmedReleaseStorage()
    manager = RunnerLeaseManager(storage, owner="unconfirmed-release-runner")
    manager.acquire()
    token = manager.fencing_token

    with pytest.raises(RuntimeError, match="release was not confirmed"):
        manager.release()

    assert manager._started is False
    assert manager.fencing_token == token
    assert manager.release()["released"] is True
    assert storage.release_attempts == 2
    assert manager.fencing_token is None



def test_runner_lease_start_failure_keeps_fence_when_cleanup_is_unconfirmed(monkeypatch):
    class StartFailureThread:
        def __init__(self, *args, **kwargs):
            pass

        def start(self):
            raise RuntimeError("heartbeat thread failed to start")

    class UnconfirmedFirstReleaseStorage(InMemoryStorage):
        def __init__(self):
            super().__init__()
            self.release_attempts = 0

        def runner_lease_release(self, owner, fencing_token):
            self.release_attempts += 1
            if self.release_attempts == 1:
                return {"released": True}
            return super().runner_lease_release(owner, fencing_token)

    monkeypatch.setattr(
        "platform_core.execution.runner_lease_manager.threading.Thread",
        StartFailureThread,
    )
    storage = UnconfirmedFirstReleaseStorage()
    manager = RunnerLeaseManager(storage, owner="thread-start-failure-runner")

    with pytest.raises(RuntimeError, match="release after heartbeat startup failure"):
        manager.acquire()

    token = manager.fencing_token
    assert type(token) is int and token > 0
    assert manager._started is False
    assert manager._thread is None

    with pytest.raises(RuntimeError, match="cleanup is pending"):
        manager.acquire()
    assert storage.release_attempts == 1

    assert manager.release()["released"] is True
    assert storage.release_attempts == 2
    assert manager.fencing_token is None

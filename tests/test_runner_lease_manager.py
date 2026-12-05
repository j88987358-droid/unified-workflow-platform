import pytest

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.memory_storage import InMemoryStorage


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

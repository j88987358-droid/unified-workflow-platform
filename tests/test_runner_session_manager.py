import pytest

from platform_core.execution.runner_session_manager import RunnerSessionManager
from platform_core.storage.memory_storage import InMemoryStorage


def test_runner_session_persists_checkpoint_and_handoff_state():
    now = {"value": 1000.0}
    storage = InMemoryStorage()
    manager = RunnerSessionManager(
        storage,
        max_runtime_seconds=100,
        safety_margin_seconds=10,
        clock=lambda: now["value"],
    )

    started = manager.start("run-1", "owner-1")
    assert started["deadline_at"] == 1100.0
    assert manager.should_handoff("owner-1") is False

    manager.checkpoint("owner-1", {"last_task_id": "task-7"})
    now["value"] = 1090.0
    assert manager.should_handoff("owner-1") is True

    finished = manager.finish("owner-1", queue_pending=True)
    assert finished["status"] == "HANDOFF_PENDING"
    assert manager.get_state()["checkpoint"] == {"last_task_id": "task-7"}


def test_runner_session_rejects_second_active_owner():
    manager = RunnerSessionManager(
        InMemoryStorage(),
        max_runtime_seconds=100,
        safety_margin_seconds=10,
        clock=lambda: 1000.0,
    )
    manager.start("run-1", "owner-1")

    with pytest.raises(RuntimeError, match="Another runner session"):
        manager.start("run-2", "owner-2")


def test_runner_session_rejects_checkpoint_from_wrong_owner():
    manager = RunnerSessionManager(
        InMemoryStorage(),
        max_runtime_seconds=100,
        safety_margin_seconds=10,
        clock=lambda: 1000.0,
    )
    manager.start("run-1", "owner-1")

    with pytest.raises(RuntimeError, match="ownership mismatch"):
        manager.checkpoint("owner-2", {"cursor": "x"})


def test_expired_session_can_be_replaced_and_retains_checkpoint():
    now = {"value": 1000.0}
    manager = RunnerSessionManager(
        InMemoryStorage(),
        max_runtime_seconds=10,
        safety_margin_seconds=2,
        clock=lambda: now["value"],
    )
    manager.start("run-1", "owner-1")
    manager.checkpoint("owner-1", {"cursor": 12})
    now["value"] = 1011.0

    resumed = manager.start("run-2", "owner-2", allow_takeover=True)
    assert resumed["generation"] == 2
    assert resumed["checkpoint"] == {"cursor": 12}



def test_failed_session_can_be_marked_recoverable_before_next_runner():
    now = {"value": 1000.0}
    storage = InMemoryStorage()
    manager = RunnerSessionManager(
        storage,
        max_runtime_seconds=100,
        safety_margin_seconds=10,
        clock=lambda: now["value"],
    )
    manager.start("run-1", "owner-1")
    manager.checkpoint("owner-1", {"cursor": 5})
    manager.abort("owner-1", reason="init failure")

    state = manager.get_state()
    assert state["status"] == "HANDOFF_PENDING"
    assert state["last_error"] == "init failure"

    with pytest.raises(RuntimeError, match="takeover requires"):
        manager.start("run-2", "owner-2")

    resumed = manager.start("run-2", "owner-2", allow_takeover=True)
    assert resumed["generation"] == 2
    assert resumed["checkpoint"] == {"cursor": 5}



def test_running_session_takeover_requires_explicit_global_lease_authority():
    now = {"value": 1000.0}
    storage = InMemoryStorage()
    manager = RunnerSessionManager(
        storage,
        max_runtime_seconds=100,
        safety_margin_seconds=10,
        clock=lambda: now["value"],
    )
    manager.start("run-1", "owner-1")

    with pytest.raises(RuntimeError, match="takeover requires"):
        manager.start("run-2", "owner-2")

    # Runtime calls this only after successfully acquiring the global lease.
    resumed = manager.start("run-2", "owner-2", allow_takeover=True)
    assert resumed["generation"] == 2
    assert resumed["owner"] == "owner-2"

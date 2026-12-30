import pytest

from platform_core.storage.apps_script_storage import AppsScriptStorage


def storage():
    return AppsScriptStorage(
        "https://script.google.com/macros/s/test-deployment/exec",
        "test-token",
    )


def test_monitoring_writes_require_fencing_context():
    client = storage()
    with pytest.raises(RuntimeError, match="active runner fencing context"):
        client.monitor_upsert({"source": "github", "source_id": "1"})


def test_monitoring_writes_forward_current_fencing_context(monkeypatch):
    client = storage()
    calls = []
    monkeypatch.setattr(
        client,
        "_request",
        lambda action, **kwargs: calls.append((action, kwargs)) or {"success": True},
    )
    client.set_monitoring_fencing_context("runner-a", 7)
    client.monitor_upsert({"source": "github", "source_id": "1"})
    client.monitor_analysis_upsert({"source": "github", "source_id": "1"})

    assert calls[0][0] == "monitor_upsert"
    assert calls[0][1]["owner"] == "runner-a"
    assert calls[0][1]["fencing_token"] == 7
    assert calls[1][0] == "monitor_analysis_upsert"
    assert calls[1][1]["fencing_token"] == 7


def test_fenced_atomic_update_uses_server_fenced_cas(monkeypatch):
    client = storage()
    calls = []

    def fake_request(action, **kwargs):
        calls.append((action, kwargs))
        if action == "get_versioned":
            return {"success": True, "found": True, "value": {"cursor": 2}, "revision": 4}
        return {"success": True, "updated": True}

    monkeypatch.setattr(client, "_request", fake_request)
    result = client.fenced_atomic_update(
        "source-state", lambda current: {**current, "cursor": 3},
        owner="runner-a", fencing_token=7,
    )

    assert result == {"cursor": 3}
    assert calls[1][0] == "fenced_compare_and_set"
    assert calls[1][1]["owner"] == "runner-a"
    assert calls[1][1]["fencing_token"] == 7
    assert calls[1][1]["expected_revision"] == 4


def test_atomic_update_retries_compare_and_set_conflict(monkeypatch):
    client = storage()
    responses = iter([
        {"success": True, "found": True, "value": 1, "revision": 1},
        {"success": True, "conflict": True, "updated": False},
        {"success": True, "found": True, "value": 2, "revision": 2},
        {"success": True, "updated": True},
    ])
    monkeypatch.setattr(client, "_request", lambda action, **kwargs: next(responses))

    assert client.atomic_update("counter", lambda value: (value or 0) + 1) == 3


def test_monitoring_fencing_context_can_be_cleared_after_runner_release():
    client = storage()
    client.set_monitoring_fencing_context("runner-a", 12)
    assert client._monitoring_fence_payload() == {
        "owner": "runner-a", "fencing_token": 12
    }

    client.clear_monitoring_fencing_context()

    with pytest.raises(RuntimeError, match="active runner fencing context"):
        client.monitor_upsert({"source": "github", "source_id": "1"})
    with pytest.raises(RuntimeError, match="active runner fencing context"):
        client.fenced_atomic_update_current("scheduler:github", lambda value: value)


def test_global_runner_lease_manager_sets_and_clears_apps_script_fence(monkeypatch):
    from platform_core.execution.global_runner_lease_manager import GlobalRunnerLeaseManager

    client = storage()
    calls = []

    def fake_request(action, **kwargs):
        calls.append((action, kwargs))
        if action == "runner_lease_acquire":
            return {"success": True, "acquired": True, "fencing_token": 19}
        if action == "runner_lease_check":
            return {"success": True, "valid": True}
        if action == "runner_lease_release":
            return {"success": True, "released": True}
        raise AssertionError(f"Unexpected storage action: {action}")

    monkeypatch.setattr(client, "_request", fake_request)
    manager = GlobalRunnerLeaseManager(
        storage=client,
        lease_seconds=30,
        heartbeat_interval=10,
        owner="runtime-integration-test",
    )

    manager.start()
    assert client._monitoring_fence_payload() == {
        "owner": "runtime-integration-test",
        "fencing_token": 19,
    }
    assert manager.check() is True
    manager.release()

    assert [action for action, _ in calls] == [
        "runner_lease_acquire",
        "runner_lease_check",
        "runner_lease_release",
    ]
    with pytest.raises(RuntimeError, match="active runner fencing context"):
        client._monitoring_fence_payload()



def test_checkpoint_writes_use_current_fencing_context(monkeypatch):
    from platform_core.persistence.checkpoint_manager import CheckpointManager

    client = storage()
    calls = []

    def fake_request(action, **kwargs):
        calls.append((action, kwargs))
        if action == "get_versioned":
            return {"success": True, "found": False, "revision": 0}
        if action == "fenced_compare_and_set":
            return {"success": True, "updated": True}
        raise AssertionError(f"Unexpected storage action: {action}")

    monkeypatch.setattr(client, "_request", fake_request)
    manager = CheckpointManager(client)

    with pytest.raises(RuntimeError, match="active runner fencing context"):
        manager.save("job", {"progress": 1})

    client.set_monitoring_fencing_context("runner-a", 21)
    saved = manager.save("job", {"progress": 2})
    assert saved["state"] == {"progress": 2}
    assert [action for action, _ in calls] == [
        "get_versioned", "fenced_compare_and_set"
    ]
    assert calls[-1][1]["owner"] == "runner-a"
    assert calls[-1][1]["fencing_token"] == 21


def test_checkpoint_delete_uses_fenced_tombstone(monkeypatch):
    from platform_core.persistence.checkpoint_manager import CheckpointManager

    client = storage()
    calls = []

    def fake_request(action, **kwargs):
        calls.append((action, kwargs))
        if action == "get_versioned":
            return {"success": True, "found": True, "value": {"state": {"x": 1}}, "revision": 3}
        if action == "fenced_compare_and_set":
            return {"success": True, "updated": True}
        raise AssertionError(f"Unexpected storage action: {action}")

    monkeypatch.setattr(client, "_request", fake_request)
    manager = CheckpointManager(client)

    with pytest.raises(RuntimeError, match="active runner fencing context"):
        manager.delete("job")

    client.set_monitoring_fencing_context("runner-a", 22)
    assert manager.delete("job") is True
    assert calls[-1][0] == "fenced_compare_and_set"
    assert calls[-1][1]["new_value"] == {"__uwp_checkpoint_deleted__": True}
    assert calls[-1][1]["fencing_token"] == 22

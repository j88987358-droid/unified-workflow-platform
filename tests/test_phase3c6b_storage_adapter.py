import json
import threading
import time
import pytest

from platform_core.storage.apps_script_storage import (
    AppsScriptStorage
)


class FakeResponse:
    def __init__(self, data, status_code=200):
        self.data = data
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception("HTTP error")

    def json(self):
        return self.data


class FakeSession:
    def __init__(self):
        self.data = {}
        self.calls = []
        self.lock = threading.Lock()
        self.revisions = {}
        self.force_conflicts = 0

    def post(self, url, json, timeout, allow_redirects):
        self.calls.append(json)

        action = json["action"]
        key = json.get("key")

        if action == "ping":
            return FakeResponse({
                "success": True,
                "status": "CONNECTED"
            })

        if action == "get_versioned":
            with self.lock:
                return FakeResponse({"success": True, "found": key in self.data, "value": self.data.get(key), "revision": self.revisions.get(key, 0)})

        if action == "compare_and_set":
            with self.lock:
                current = self.revisions.get(key, 0)
                if self.force_conflicts:
                    self.force_conflicts -= 1
                    return FakeResponse({"success": True, "updated": False, "conflict": True, "revision": current})
                if json.get("expected_revision") != current:
                    return FakeResponse({"success": True, "updated": False, "conflict": True, "revision": current})
                self.data[key] = json.get("new_value")
                self.revisions[key] = current + 1
                return FakeResponse({"success": True, "updated": True, "revision": current + 1})

        if action == "set":
            self.data[key] = json.get("value")
            self.revisions[key] = self.revisions.get(key, 0) + 1
            return FakeResponse({
                "success": True,
                "action": "SET",
                "key": key
            })

        if action == "get":
            if key not in self.data:
                return FakeResponse({
                    "success": True,
                    "found": False,
                    "value": None
                })

            return FakeResponse({
                "success": True,
                "found": True,
                "value": self.data[key]
            })

        if action == "delete":
            self.data.pop(key, None)
            return FakeResponse({
                "success": True,
                "action": "DELETE",
                "key": key
            })

        if action == "runner_lease_acquire":
            with self.lock:
                current = getattr(self, "runner_lease", None)
                if current and current["expires_at"] > time.time():
                    return FakeResponse({"success": True, "acquired": False, **current})
                token = getattr(self, "next_fencing_token", 0) + 1
                self.next_fencing_token = token
                self.runner_lease = {
                    "owner": json.get("owner"),
                    "fencing_token": token,
                    "expires_at": time.time() + json.get("lease_seconds", 180),
                }
                return FakeResponse({"success": True, "acquired": True, **self.runner_lease})

        if action == "runner_lease_heartbeat":
            with self.lock:
                current = getattr(self, "runner_lease", None)
                if not current or current["owner"] != json.get("owner") or current["fencing_token"] != json.get("fencing_token") or current["expires_at"] <= time.time():
                    return FakeResponse({"success": True, "valid": False})
                current["expires_at"] = time.time() + json.get("lease_seconds", 180)
                return FakeResponse({"success": True, "valid": True, **current})

        if action == "runner_lease_check":
            with self.lock:
                current = getattr(self, "runner_lease", None)
                valid = bool(current and current["owner"] == json.get("owner") and current["fencing_token"] == json.get("fencing_token") and current["expires_at"] > time.time())
                return FakeResponse({"success": True, "valid": valid})

        if action == "runner_lease_release":
            with self.lock:
                current = getattr(self, "runner_lease", None)
                if not current or current["owner"] != json.get("owner") or current["fencing_token"] != json.get("fencing_token"):
                    return FakeResponse({"success": True, "released": False})
                self.runner_lease = None
                return FakeResponse({"success": True, "released": True})

        if action == "fenced_compare_and_set":
            with self.lock:
                current_lease = getattr(self, "runner_lease", None)
                valid = bool(current_lease and current_lease["owner"] == json.get("owner") and current_lease["fencing_token"] == json.get("fencing_token") and current_lease["expires_at"] > time.time())
                if not valid:
                    return FakeResponse({"success": False, "error": "STALE_RUNNER_FENCE"})
                current_revision = self.revisions.get(key, 0)
                if json.get("expected_revision") != current_revision:
                    return FakeResponse({"success": True, "updated": False, "conflict": True, "revision": current_revision})
                self.data[key] = json.get("new_value")
                self.revisions[key] = current_revision + 1
                return FakeResponse({"success": True, "updated": True, "revision": current_revision + 1})

        if action == "lease_inspect":
            return FakeResponse({
                "success": True,
                "active": False,
                "owner": None,
                "expires_at": None,
            })

        return FakeResponse({
            "success": False,
            "error": "UNKNOWN_ACTION"
        })


def make_storage(session=None):
    storage = AppsScriptStorage(
        url="https://script.google.com/macros/s/test/exec",
        token="test-token",
        session=session or FakeSession()
    )
    # Monitoring writes now require the same runner fence used in production.
    storage.set_monitoring_fencing_context("test-runner", 1)
    return storage


def test_constructor_requires_credentials():
    with pytest.raises(ValueError):
        AppsScriptStorage("", "token")

    with pytest.raises(ValueError):
        AppsScriptStorage(
            "https://script.google.com/macros/s/test/exec",
            ""
        )


def test_constructor_rejects_invalid_url():
    with pytest.raises(ValueError):
        AppsScriptStorage(
            "https://example.com",
            "test-token"
        )


@pytest.mark.parametrize("url", [
    " https://script.google.com/macros/s/test/exec ",
    '"https://script.google.com/macros/s/test/exec"',
    "'https://script.google.com/macros/s/test/exec'",
])
def test_constructor_normalizes_wrapped_apps_script_url(url):
    storage = AppsScriptStorage(url, "test-token", session=FakeSession())
    assert storage.url == "https://script.google.com/macros/s/test/exec"


def test_constructor_rejects_non_deployment_apps_script_url():
    with pytest.raises(ValueError, match="Invalid Google Apps Script URL"):
        AppsScriptStorage(
            "https://script.google.com/home",
            "test-token"
        )


@pytest.mark.parametrize("url", [
    "https://script.google.com/macros/s/test/exec/",
    "https://script.google.com/macros/s/test/exec?usp=sharing",
    "https://script.google.com/macros/u/0/s/test/exec",
    "https://script.google.com/a/macros/example.com/test/exec",
])
def test_constructor_accepts_supported_apps_script_deployment_url_variants(url):
    storage = AppsScriptStorage(url, "test-token", session=FakeSession())
    assert storage.url == url


def test_health_check():
    storage = make_storage()
    assert storage.health_check() is True


def test_set_and_get():
    storage = make_storage()

    value = {
        "name": "AI Workflow",
        "status": "active",
        "count": 10
    }

    storage.set("test:key", value)

    assert storage.get("test:key") == value


def test_missing_key_returns_none():
    storage = make_storage()
    assert storage.get("missing:key") is None


def test_update_existing_value():
    storage = make_storage()

    storage.set("test:key", {"version": 1})
    storage.set("test:key", {"version": 2})

    assert storage.get("test:key") == {"version": 2}


def test_delete():
    storage = make_storage()

    storage.set("test:key", {"value": 100})
    storage.delete("test:key")

    assert storage.get("test:key") is None


def test_separate_instances_share_same_backend():
    session = FakeSession()

    storage_a = make_storage(session)
    storage_b = make_storage(session)

    storage_a.set("shared:key", {"status": "saved"})

    assert storage_b.get("shared:key") == {
        "status": "saved"
    }


def test_failed_api_response():
    class FailedSession:
        def post(self, *args, **kwargs):
            return FakeResponse({
                "success": False,
                "error": "UNAUTHORIZED"
            })

    storage = make_storage(FailedSession())

    with pytest.raises(RuntimeError, match="UNAUTHORIZED"):
        storage.get("test:key")


def test_adapter_sends_token():
    session = FakeSession()
    storage = make_storage(session)

    storage.health_check()

    assert session.calls[0]["token"] == "test-token"


def test_complex_json_values():
    storage = make_storage()

    value = {
        "tasks": [
            {"id": "task-1", "status": "PENDING"},
            {"id": "task-2", "status": "SUCCESS"}
        ],
        "metadata": {
            "retry_count": 3,
            "enabled": True
        }
    }

    storage.set("complex:key", value)

    assert storage.get("complex:key") == value


def test_lease_inspect_returns_authoritative_backend_state():
    storage = make_storage()
    result = storage.lease_inspect("task-123")
    assert result["success"] is True
    assert result["active"] is False


def test_atomic_update_retries_revision_conflict_and_preserves_update():
    session = FakeSession()
    storage = make_storage(session)
    storage.set("counter", {"value": 0})
    session.force_conflicts = 1
    result = storage.atomic_update("counter", lambda current: {"value": current["value"] + 1})
    assert result == {"value": 1}
    assert storage.get("counter") == {"value": 1}


def test_atomic_update_concurrent_instances_do_not_lose_increments():
    from concurrent.futures import ThreadPoolExecutor
    session = FakeSession()
    storages = [make_storage(session) for _ in range(10)]
    storages[0].set("counter", {"value": 0})
    def increment(storage):
        return storage.atomic_update("counter", lambda current: {"value": current["value"] + 1}, max_retries=100)
    with ThreadPoolExecutor(max_workers=10) as pool:
        list(pool.map(increment, storages))
    assert storages[0].get("counter") == {"value": 10}


def test_atomic_update_fails_after_bounded_conflicts():
    session = FakeSession()
    session.force_conflicts = 2
    storage = make_storage(session)
    with pytest.raises(RuntimeError, match="exceeded 2 retries"):
        storage.atomic_update("counter", lambda current: {"value": 1}, max_retries=2)


def test_persistent_task_manager_uses_apps_script_atomic_update_across_instances():
    from concurrent.futures import ThreadPoolExecutor
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    session = FakeSession()
    managers = [PersistentTaskManager(make_storage(session)) for _ in range(5)]
    def create(index):
        return managers[index].create_task("worker", idempotency_key=f"job-{index}")
    with ThreadPoolExecutor(max_workers=5) as pool:
        created = list(pool.map(create, range(5)))
    assert len({task["task_id"] for task in created}) == 5
    assert len(managers[0].list_tasks()) == 5



def test_monitor_upsert_audits_url_format_without_logging_url_values(capsys):
    class CaptureSession:
        def __init__(self):
            self.payload = None

        def post(self, url, json, timeout, allow_redirects):
            self.payload = json
            return FakeResponse({"success": True, "inserted": True})

    session = CaptureSession()
    storage = make_storage(session)
    record = {
        "source": "hackernews",
        "source_id": "50733215",
        "url": "[https://example.test/story](https://example.test/story)",
        "raw_payload": {"url": "https://example.test/story"},
    }

    result = storage.monitor_upsert(record)

    output = capsys.readouterr().out
    assert result["success"] is True
    assert "storage_monitor_url_audit source=hackernews" in output
    assert "url_markdown=True" in output
    assert "raw_payload_url_markdown=False" in output
    assert "example.test" not in output
    assert session.payload["record"] == record

def test_failed_api_response_includes_action_name():
    class UnknownActionSession:
        def post(self, *args, **kwargs):
            return FakeResponse({
                "success": False,
                "error": "UNKNOWN_ACTION"
            })

    storage = make_storage(UnknownActionSession())

    with pytest.raises(
        RuntimeError,
        match=r"Storage API action 'get' failed: UNKNOWN_ACTION"
    ):
        storage.get("diagnostic:key")



def test_apps_script_adapter_global_lease_fenced_checkpoint_and_successor_resume():
    session = FakeSession()
    runner_a = AppsScriptStorage(
        "https://script.google.com/macros/s/test/exec", "test-token", session=session
    )
    runner_b = AppsScriptStorage(
        "https://script.google.com/macros/s/test/exec", "test-token", session=session
    )

    acquired = runner_a.runner_lease_acquire("runner-a", lease_seconds=180)
    assert acquired["acquired"] is True
    fence = acquired["fencing_token"]

    # A second runtime cannot take the global lease while runner A is active.
    blocked = runner_b.runner_lease_acquire("runner-b", lease_seconds=180)
    assert blocked["acquired"] is False

    runner_a.set_monitoring_fencing_context("runner-a", fence)
    checkpoint = {"session_id": "session-a", "completed": ["task-1"], "pending": ["task-2"]}
    saved = runner_a.fenced_atomic_update(
        "runtime:checkpoint", lambda _current: checkpoint, "runner-a", fence
    )
    assert saved == checkpoint
    assert runner_b.get("runtime:checkpoint") == checkpoint

    # The current lease owner can heartbeat and release; only then can a successor acquire.
    assert runner_a.runner_lease_heartbeat("runner-a", fence, 180)["valid"] is True
    assert runner_a.runner_lease_release("runner-a", fence)["released"] is True

    successor = runner_b.runner_lease_acquire("runner-b", lease_seconds=180)
    assert successor["acquired"] is True
    assert successor["fencing_token"] > fence

    # The previous runner's fence is rejected after successor takeover.
    with pytest.raises(RuntimeError, match="STALE_RUNNER_FENCE"):
        runner_a.fenced_atomic_update(
            "runtime:checkpoint",
            lambda current: {**current, "unsafe": True},
            "runner-a",
            fence,
        )
    assert runner_b.get("runtime:checkpoint") == checkpoint
    assert runner_b.runner_lease_release("runner-b", successor["fencing_token"])["released"] is True


def test_apps_script_adapter_requires_fence_for_monitoring_mutations():
    storage = AppsScriptStorage(
        "https://script.google.com/macros/s/test/exec", "test-token", session=FakeSession()
    )
    with pytest.raises(RuntimeError, match="active runner fencing context"):
        storage.monitor_upsert({"source": "hackernews", "source_id": "123"})


def test_apps_script_persistent_queue_survives_runner_handoff_and_resumes_in_successor():
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager

    session = FakeSession()
    runner_a = AppsScriptStorage(
        "https://script.google.com/macros/s/test/exec", "test-token", session=session
    )
    runner_b = AppsScriptStorage(
        "https://script.google.com/macros/s/test/exec", "test-token", session=session
    )

    lease_a = runner_a.runner_lease_acquire("runner-a", lease_seconds=180)
    assert lease_a["acquired"] is True
    manager_a = PersistentTaskManager(
        runner_a, fencing_context=("runner-a", lease_a["fencing_token"])
    )
    task = manager_a.create_task(
        "business_analysis",
        payload={"source": "hackernews", "source_id": "50733215"},
        priority=2,
        idempotency_key="hackernews:50733215:analysis",
    )
    assert task["status"] == "PENDING"
    assert runner_a.runner_lease_release(
        "runner-a", lease_a["fencing_token"]
    )["released"] is True

    # A fresh storage adapter and task manager represent a new GitHub runner.
    lease_b = runner_b.runner_lease_acquire("runner-b", lease_seconds=180)
    assert lease_b["acquired"] is True
    manager_b = PersistentTaskManager(
        runner_b, fencing_context=("runner-b", lease_b["fencing_token"])
    )

    restored = manager_b.get_task(task["task_id"])
    assert restored["task_id"] == task["task_id"]
    assert restored["payload"] == {
        "source": "hackernews", "source_id": "50733215"
    }
    assert manager_b.get_next_pending_task()["task_id"] == task["task_id"]

    # Idempotent replay after handoff must return the saved task, not duplicate it.
    replay = manager_b.create_task(
        "business_analysis",
        payload={"source": "hackernews", "source_id": "50733215"},
        priority=2,
        idempotency_key="hackernews:50733215:analysis",
    )
    assert replay["task_id"] == task["task_id"]
    assert len(manager_b.list_tasks()) == 1
    assert runner_b.runner_lease_release(
        "runner-b", lease_b["fencing_token"]
    )["released"] is True


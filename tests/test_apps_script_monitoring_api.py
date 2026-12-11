from platform_core.storage.apps_script_storage import AppsScriptStorage


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self):
        self.calls = []

    def post(self, url, json, timeout, allow_redirects):
        self.calls.append({"url": url, "json": json, "timeout": timeout})
        return FakeResponse({"success": True, "acquired": True, "valid": True, "fencing_token": 1})


def make_storage():
    session = FakeSession()
    storage = AppsScriptStorage(
        "https://script.google.com/macros/s/deployment-id/exec",
        "test-token",
        session=session,
    )
    storage.set_monitoring_fencing_context("runner-a", 7)
    return storage, session


def test_global_runner_lease_actions_use_shared_api():
    storage, session = make_storage()
    storage.runner_lease_acquire("runner-a", 180)
    storage.runner_lease_heartbeat("runner-a", 1, 180)
    storage.runner_lease_check("runner-a", 1)
    storage.runner_lease_release("runner-a", 1)

    assert [call["json"]["action"] for call in session.calls] == [
        "runner_lease_acquire",
        "runner_lease_heartbeat",
        "runner_lease_check",
        "runner_lease_release",
    ]
    assert all(call["json"]["token"] == "test-token" for call in session.calls)


def test_monitoring_records_are_sent_as_structured_payloads():
    storage, session = make_storage()
    item = {"source": "reddit", "source_id": "post-1", "content": "Raw text"}
    analysis = {"source": "reddit", "source_id": "post-1", "score": 91}

    storage.monitor_upsert(item)
    storage.monitor_analysis_upsert(analysis)

    assert session.calls[0]["json"]["action"] == "monitor_upsert"
    assert session.calls[0]["json"]["record"] == item
    assert session.calls[0]["json"]["owner"] == "runner-a"
    assert session.calls[0]["json"]["fencing_token"] == 7
    assert session.calls[1]["json"]["action"] == "monitor_analysis_upsert"
    assert session.calls[1]["json"]["record"] == analysis
    assert session.calls[1]["json"]["owner"] == "runner-a"
    assert session.calls[1]["json"]["fencing_token"] == 7


def test_monitoring_write_requires_fencing_context():
    storage, _ = make_storage()
    storage._monitoring_fencing_context = None
    import pytest
    with pytest.raises(RuntimeError, match="active runner fencing context"):
        storage.monitor_upsert({"source": "reddit", "source_id": "x"})

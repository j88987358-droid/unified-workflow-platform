import pytest

from platform_core.plugin_system.dynamic_worker_loader import DynamicWorkerLoader


WORKERS = [
    "github_issues_collector",
    "stackexchange_collector",
    "hackernews_collector",
    "discourse_collector",
    "devto_collector",
    "lemmy_collector",
    "mastodon_collector",
]


class FencedStorageStub:
    def __init__(self):
        self.owner = "integration-test-runner"
        self.fencing_token = 41
        self.items = {}

    def monitor_upsert(self, record):
        assert self.owner
        assert self.fencing_token == 41
        key = (record["source"], record["source_id"])
        inserted = key not in self.items
        self.items[key] = dict(record)
        return {"inserted": inserted, "updated": not inserted}

    def monitor_analysis_upsert(self, record):
        assert self.owner
        assert self.fencing_token == 41
        return {"inserted": True}


@pytest.mark.parametrize("worker_id", WORKERS)
def test_each_public_worker_loads_initializes_and_shuts_down(worker_id):
    storage = FencedStorageStub()
    loader = DynamicWorkerLoader(approved_worker_ids=WORKERS)
    discovered = {item["id"] for item in loader.discover()}
    assert set(WORKERS).issubset(discovered)

    result = loader.load(worker_id, {"storage": storage})
    assert result["status"] == "READY"
    assert loader.health_check(worker_id) is True
    assert loader.unload(worker_id) is True
    assert worker_id not in loader.manager.workers


def test_worker_failure_is_isolated_from_other_loaded_workers():
    storage = FencedStorageStub()
    loader = DynamicWorkerLoader(approved_worker_ids=WORKERS)
    loader.discover()
    loader.load("github_issues_collector", {"storage": storage})
    loader.load("devto_collector", {"storage": storage})

    github = loader.manager.workers["github_issues_collector"]
    devto = loader.manager.workers["devto_collector"]
    github.execute = lambda task: (_ for _ in ()).throw(RuntimeError("simulated failure"))

    with pytest.raises(RuntimeError, match="simulated failure"):
        loader.execute("github_issues_collector", {"payload": {"data": {}}})

    assert loader.manager.status["github_issues_collector"] == "ERROR"
    assert loader.health_check("devto_collector") is True
    assert loader.manager.status["devto_collector"] == "READY"
    loader.shutdown_all()


def test_monitoring_repository_routes_item_through_fenced_storage_adapter():
    from platform_core.monitoring.monitoring_repository import MonitoringRepository

    storage = FencedStorageStub()
    repository = MonitoringRepository(storage)
    result = repository.save_item({
        "source": "github",
        "source_id": "issue-123",
        "title": "Integration fixture",
    })

    assert result["inserted"] is True
    assert ("github", "issue-123") in storage.items
    assert storage.items[("github", "issue-123")]["processing_status"] == "NEW"


def test_monitoring_repository_uses_real_storage_adapter_fencing_payload():
    from platform_core.monitoring.monitoring_repository import MonitoringRepository
    from platform_core.storage.apps_script_storage import AppsScriptStorage

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {"success": True, "inserted": True}

    class Session:
        def __init__(self):
            self.payloads = []

        def post(self, url, json, timeout, allow_redirects):
            self.payloads.append(json)
            return Response()

    session = Session()
    storage = AppsScriptStorage(
        "https://script.google.com/macros/s/test-deployment/exec",
        "test-token",
        session=session,
    )
    storage.set_monitoring_fencing_context("integration-runner", 77)
    repository = MonitoringRepository(storage)

    repository.save_item({
        "source": "github",
        "source_id": "issue-456",
        "title": "Fenced adapter test",
    })

    assert len(session.payloads) == 1
    payload = session.payloads[0]
    assert payload["action"] == "monitor_upsert"
    assert payload["owner"] == "integration-runner"
    assert payload["fencing_token"] == 77
    assert payload["record"]["source_id"] == "issue-456"

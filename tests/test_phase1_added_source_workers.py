"""Smoke tests for the four public-source workers added in Phase 1."""
import importlib.util
from pathlib import Path

from platform_core.storage.memory_storage import InMemoryStorage


def _load_worker(relative_path, module_name):
    path = Path(relative_path)
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeResponse:
    status_code = 200
    headers = {}

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.headers = {}
        self.closed = False
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        return FakeResponse(self.payload)

    def close(self):
        self.closed = True


def test_discourse_worker_saves_public_topic():
    module = _load_worker(
        "plugins/workers/discourse_collector/worker.py",
        "phase1_discourse_worker",
    )
    storage = InMemoryStorage()
    worker = module.DiscourseCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession({
        "topic_list": {"topics": [{
            "id": 812, "title": "Automate repetitive work",
            "slug": "automate-repetitive-work",
            "created_at": "2026-12-31T12:00:00Z",
            "last_poster_username": "public-user",
            "like_count": 4, "posts_count": 3,
        }]}
    })
    worker.session = fake

    result = worker.execute({"payload": {"data": {"limit": 10}}})

    assert result["source"] == "discourse"
    assert result["saved"] == 1
    assert result["inserted_count"] == 1
    assert ("monitor_item", "discourse", "812") in storage.data
    worker.shutdown()
    assert fake.closed is True


def test_devto_worker_saves_public_article():
    module = _load_worker(
        "plugins/workers/devto_collector/worker.py",
        "phase1_devto_worker",
    )
    storage = InMemoryStorage()
    worker = module.DevToCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession([{
        "id": 913, "title": "Automating manual reports",
        "url": "https://dev.to/public-user/automating-manual-reports",
        "published_at": "2026-12-31T12:00:00Z",
        "user": {"username": "public-user"},
        "positive_reactions_count": 6, "comments_count": 2,
        "tag_list": ["automation"],
    }])
    worker.session = fake

    result = worker.execute({"payload": {"data": {"limit": 10}}})

    assert result["source"] == "devto"
    assert result["saved"] == 1
    assert result["inserted_count"] == 1
    assert ("monitor_item", "devto", "913") in storage.data
    worker.shutdown()
    assert fake.closed is True


def test_lemmy_worker_saves_public_post():
    module = _load_worker(
        "plugins/workers/lemmy_collector/worker.py",
        "phase1_lemmy_worker",
    )
    storage = InMemoryStorage()
    worker = module.LemmyCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession({"posts": [{
        "post": {
            "id": 714, "name": "Automate repetitive business tasks",
            "published": "2026-12-31T12:00:00Z",
            "ap_id": "https://lemmy.world/post/714",
            "url": "https://lemmy.world/post/714",
        },
        "creator": {"name": "public-user"},
        "community": {"name": "automation"},
    }]})
    worker.session = fake

    result = worker.execute({"payload": {"data": {"limit": 10}}})

    assert result["source"] == "lemmy"
    assert result["saved"] == 1
    assert result["inserted_count"] == 1
    assert ("monitor_item", "lemmy", "714") in storage.data
    worker.shutdown()
    assert fake.closed is True


def test_mastodon_worker_saves_public_status_without_stream_dependency():
    module = _load_worker(
        "plugins/workers/mastodon_collector/worker.py",
        "phase1_mastodon_worker",
    )
    storage = InMemoryStorage()
    worker = module.MastodonCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession([{
        "id": "615", "created_at": "2026-12-31T12:00:00Z",
        "url": "https://mastodon.social/@public-user/615",
        "content": "<p>Automate repetitive work</p>",
        "account": {"acct": "public-user"},
        "favourites_count": 5, "replies_count": 1,
        "tags": [{"name": "automation"}],
        "visibility": "public",
    }])
    worker.session = fake

    result = worker.execute({"payload": {"data": {"limit": 10, "mode": "poll"}}})

    assert result["source"] == "mastodon"
    assert result["saved"] == 1
    assert result["inserted_count"] == 1
    assert ("monitor_item", "mastodon", "615") in storage.data
    worker.shutdown()
    assert fake.closed is True


def test_all_seven_public_workers_register_with_shared_storage(tmp_path):
    import json

    from platform_core.monitoring.health_monitor import HealthMonitor
    from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
    from platform_core.plugin_system.worker_manager import WorkerManager

    worker_ids = [
        "github_issues_collector",
        "stackexchange_collector",
        "hackernews_collector",
        "discourse_collector",
        "devto_collector",
        "lemmy_collector",
        "mastodon_collector",
    ]
    approval_file = tmp_path / "registration-approvals.json"
    approval_file.write_text(
        json.dumps({
            "approved_plugin_ids": [],
            "approved_worker_ids": worker_ids,
        }),
        encoding="utf-8",
    )

    class FakeRuntime:
        initialized = True

        def __init__(self, storage):
            self.task_storage = storage
            self.worker_manager = WorkerManager()
            self.health_monitor = HealthMonitor()

    storage = InMemoryStorage()
    runtime = FakeRuntime(storage)
    registrar = AutomaticRegistrar(
        runtime,
        approval_file=str(approval_file),
    )

    report = registrar.register_all(context={"storage": storage})

    assert report["worker_count"] == 7
    assert report["error_count"] == 0
    assert set(report["workers"]) == set(worker_ids)
    assert all(
        runtime.worker_manager.health_check(worker_id)
        for worker_id in worker_ids
    )
    registrar.shutdown()

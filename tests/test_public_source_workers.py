import importlib.util
import sys
import types
from pathlib import Path

from platform_core.storage.memory_storage import InMemoryStorage


def _load_worker(relative_path, module_name):
    path = Path(relative_path)
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeHTTPSession:
    def __init__(self):
        self.headers = {}
        self.closed = False

    def get(self, url, timeout):
        if url.endswith("/topstories.json"):
            return FakeResponse([101, 102])
        story_id = int(url.rsplit("/", 1)[-1].split(".", 1)[0])
        return FakeResponse({
            "id": story_id,
            "type": "story",
            "title": f"Story {story_id}",
            "by": "author",
            "time": 1700000000,
            "score": 5,
            "descendants": 2,
            "url": f"https://example.com/{story_id}",
        })

    def close(self):
        self.closed = True


def test_hackernews_url_normalization_is_strict_and_preserves_raw_values():
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_url_normalization",
    )

    assert module._normalize_story_url(
        "[https://deepmind.google/models/gemma/cellgemma/](https://deepmind.google/models/gemma/cellgemma/)"
    ) == "https://deepmind.google/models/gemma/cellgemma/"
    nested_markdown = (
        r"[[https://deepmind.google/models/gemma/cellgemma/\\](https://deepmind.google/models/gemma/cellgemma/)]"
        r"(https://deepmind.google/models/gemma/cellgemma/]\\(https://deepmind.google/models/gemma/cellgemma/\\))"
    )
    assert module._normalize_story_url(nested_markdown) == (
        "https://deepmind.google/models/gemma/cellgemma/"
    )
    assert module._normalize_story_url("https://example.com/path") == "https://example.com/path"
    malformed = "[read more](https://example.com)"
    assert module._normalize_story_url(malformed) == malformed
    assert module._normalize_story_url("[https://a.example](https://b.example)") == (
        "[https://a.example](https://b.example)"
    )
    assert module._normalize_story_url(None) is None


def test_hackernews_worker_persists_public_stories(monkeypatch):
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_worker",
    )
    worker = module.HackerNewsCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    fake_session = FakeHTTPSession()
    worker.session = fake_session

    result = worker.execute({"payload": {"data": {"limit": 2}}})

    assert result["source"] == "hackernews"
    assert result["saved"] == 2
    assert result["requested"] == 2
    assert result["markdown_url_inputs"] == 0
    assert result["normalized_url_outputs"] == 0
    assert ("monitor_item", "hackernews", "101") in worker.repository.storage.data
    worker.shutdown()
    assert fake_session.closed is True


def test_reddit_worker_collects_posts_only(monkeypatch):
    module = _load_worker(
        "plugins/workers/reddit_collector/worker.py",
        "test_reddit_worker",
    )

    class FakePost:
        id = "abc123"
        title = "Pain point"
        selftext = "Manual repetitive work"
        author = "user1"
        permalink = "/r/test/comments/abc123/example/"
        created_utc = 1700000000
        num_comments = 4
        score = 9
        is_self = True
        link_flair_text = None

    class FakeSubreddit:
        def new(self, limit):
            assert limit == 3
            return [FakePost()]

    class FakeReddit:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def subreddit(self, name):
            assert name == "testsub"
            return FakeSubreddit()

    monkeypatch.setenv("REDDIT_CLIENT_ID", "test-id")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("UWP_REDDIT_SUBREDDITS", "testsub")
    monkeypatch.setitem(
        sys.modules,
        "praw",
        types.SimpleNamespace(Reddit=FakeReddit),
    )

    worker = module.RedditCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    result = worker.execute({"payload": {"data": {"limit": 3}}})

    assert result == {"source": "reddit", "saved": 1, "subreddits": 1, "credential_clients": 1}
    worker.shutdown()


def test_collector_task_seeding_is_idempotent_per_hour():
    from scripts.run_runner_session import _ensure_collector_tasks

    class FakeTaskManager:
        def __init__(self):
            self.by_key = {}

        def create_task(self, task_type, payload, priority, idempotency_key):
            if idempotency_key not in self.by_key:
                self.by_key[idempotency_key] = {
                    "task_id": f"task-{len(self.by_key) + 1}",
                    "task_type": task_type,
                    "payload": payload,
                    "priority": priority,
                }
            return self.by_key[idempotency_key]

    manager = FakeTaskManager()
    first = _ensure_collector_tasks(manager, ["hackernews_collector"])
    second = _ensure_collector_tasks(manager, ["hackernews_collector"])

    assert first == second
    assert len(manager.by_key) == 1


def test_approved_hackernews_worker_registers_with_shared_storage():
    from platform_core.monitoring.health_monitor import HealthMonitor
    from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
    from platform_core.plugin_system.worker_manager import WorkerManager

    class FakeRuntime:
        initialized = True

        def __init__(self, storage):
            self.task_storage = storage
            self.worker_manager = WorkerManager()
            self.health_monitor = HealthMonitor()

    storage = InMemoryStorage()
    runtime = FakeRuntime(storage)
    registrar = AutomaticRegistrar(runtime)

    report = registrar.register_all(context={"storage": storage})

    assert report["worker_count"] == 1
    assert "hackernews_collector" in report["workers"]
    assert runtime.worker_manager.health_check("hackernews_collector") is True
    registrar.shutdown()


def test_collector_task_seeding_uses_persistent_idempotency():
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from scripts.run_runner_session import _ensure_collector_tasks

    manager = PersistentTaskManager(InMemoryStorage())
    first = _ensure_collector_tasks(manager, ["hackernews_collector"])
    second = _ensure_collector_tasks(manager, ["hackernews_collector"])

    assert first == second
    assert len(manager.list_tasks(status="PENDING")) == 1


def test_hackernews_worker_normalizes_urls_before_shared_storage_upsert(monkeypatch):
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_worker_normalizes_before_storage",
    )
    markdown_url = (
        "[https://www.honest-broker.com/p/dont-trust-people-who-talk-like-this]"
        "(https://www.honest-broker.com/p/dont-trust-people-who-talk-like-this)"
    )
    expected_url = "https://www.honest-broker.com/p/dont-trust-people-who-talk-like-this"

    class CaptureStorage:
        def __init__(self):
            self.records = []

        def monitor_upsert(self, record):
            self.records.append(record)
            return {"success": True}

        def monitor_analysis_upsert(self, record):
            return {"success": True}

    class OneStorySession(FakeHTTPSession):
        def get(self, url, timeout):
            if url.endswith("/topstories.json"):
                return FakeResponse([50728302])
            return FakeResponse({
                "id": 50728302,
                "type": "story",
                "title": "Don't Trust People Who Talk Like This",
                "by": "baud147258",
                "time": 1796215043,
                "score": 951,
                "descendants": 419,
                "url": markdown_url,
            })

    storage = CaptureStorage()
    worker = module.HackerNewsCollectorWorker()
    worker.initialize({"storage": storage})
    worker.session = OneStorySession()

    result = worker.execute({"payload": {"data": {"limit": 1}}})

    assert result == {
        "source": "hackernews",
        "saved": 1,
        "requested": 1,
        "markdown_url_inputs": 1,
        "normalized_url_outputs": 1,
    }
    assert len(storage.records) == 1
    assert storage.records[0]["url"] == expected_url
    assert storage.records[0]["raw_payload"]["url"] == expected_url



def test_hackernews_worker_skips_deleted_dead_and_non_story_items():
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_worker_filters_unavailable_items",
    )

    class MixedItemsSession(FakeHTTPSession):
        def get(self, url, timeout):
            if url.endswith("/topstories.json"):
                return FakeResponse([201, 202, 203, 204])
            story_id = int(url.rsplit("/", 1)[-1].split(".", 1)[0])
            items = {
                201: {
                    "id": 201, "type": "story", "title": "Available",
                    "by": "writer", "time": 1700000000, "score": 7,
                    "descendants": 1,
                },
                202: {
                    "id": 202, "type": "story", "title": "Deleted",
                    "deleted": True,
                },
                203: {
                    "id": 203, "type": "story", "title": "Dead",
                    "dead": True,
                },
                204: {
                    "id": 204, "type": "comment", "text": "Not a story",
                },
            }
            return FakeResponse(items[story_id])

    storage = InMemoryStorage()
    worker = module.HackerNewsCollectorWorker()
    worker.initialize({"storage": storage})
    worker.session = MixedItemsSession()

    result = worker.execute({"payload": {"data": {"limit": 4}}})

    assert result["requested"] == 4
    assert result["saved"] == 1
    assert ("monitor_item", "hackernews", "201") in storage.data
    assert ("monitor_item", "hackernews", "202") not in storage.data
    assert ("monitor_item", "hackernews", "203") not in storage.data
    assert ("monitor_item", "hackernews", "204") not in storage.data


def test_hackernews_worker_uses_item_page_when_story_has_no_external_url():
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_worker_missing_external_url",
    )

    class NoUrlSession(FakeHTTPSession):
        def get(self, url, timeout):
            if url.endswith("/topstories.json"):
                return FakeResponse([301])
            return FakeResponse({
                "id": 301, "type": "story", "title": "Ask HN",
                "by": "writer", "time": 1700000000, "score": 3,
                "descendants": 0, "url": None,
            })

    storage = InMemoryStorage()
    worker = module.HackerNewsCollectorWorker()
    worker.initialize({"storage": storage})
    worker.session = NoUrlSession()

    result = worker.execute({"payload": {"data": {"limit": 1}}})

    assert result["saved"] == 1
    saved = storage.data[("monitor_item", "hackernews", "301")]
    assert saved["url"] == "https://news.ycombinator.com/item?id=301"


def test_hackernews_worker_configures_retry_for_transient_api_failures():
    module = _load_worker(
        "plugins/workers/hackernews_collector/worker.py",
        "test_hn_worker_retry_policy",
    )
    worker = module.HackerNewsCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})

    adapter = worker.session.get_adapter("https://")
    retry = adapter.max_retries

    assert retry.total == 4
    assert retry.connect == 4
    assert retry.read == 4
    assert retry.status == 4
    assert retry.status_forcelist == (429, 500, 502, 503, 504)
    assert retry.respect_retry_after_header is True
    assert retry.allowed_methods == frozenset({"GET"})
    worker.shutdown()



def test_reddit_worker_closes_praw_session_on_shutdown(monkeypatch):
    module = _load_worker(
        "plugins/workers/reddit_collector/worker.py",
        "test_reddit_worker_closes_session",
    )

    class FakePost:
        id = "close-test"
        title = "Test"
        selftext = ""
        author = None
        permalink = "/r/test/comments/close-test/"
        created_utc = 1700000000
        num_comments = 0
        score = 1
        is_self = True
        link_flair_text = None

    class FakeSubreddit:
        def new(self, limit):
            return [FakePost()]

    class FakeReddit:
        def __init__(self, **kwargs):
            self.closed = False

        def subreddit(self, name):
            return FakeSubreddit()

        def close(self):
            self.closed = True

    client = {}

    def create_client(**kwargs):
        client["instance"] = FakeReddit(**kwargs)
        return client["instance"]

    monkeypatch.setenv("REDDIT_CLIENT_ID", "test-id")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("UWP_REDDIT_SUBREDDITS", "testsub")
    monkeypatch.setitem(
        sys.modules,
        "praw",
        types.SimpleNamespace(Reddit=create_client),
    )

    worker = module.RedditCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    worker.shutdown()

    assert client["instance"].closed is True
    assert worker.reddit is None


def test_reddit_worker_distributes_twenty_subreddits_across_three_clients(monkeypatch):
    module = _load_worker(
        "plugins/workers/reddit_collector/worker.py",
        "test_reddit_three_clients",
    )
    names = [f"sub{i:02d}" for i in range(1, 21)]
    created = []

    class FakeSubreddit:
        def __init__(self, client_index, name):
            self.client_index = client_index
            self.name = name

        def new(self, limit):
            assert limit == 2
            return []

    class FakeReddit:
        def __init__(self, **kwargs):
            self.client_index = len(created)
            self.kwargs = kwargs
            self.requested = []
            self.closed = False
            created.append(self)

        def subreddit(self, name):
            self.requested.append(name)
            return FakeSubreddit(self.client_index, name)

        def close(self):
            self.closed = True

    for index in range(1, 4):
        monkeypatch.setenv(f"REDDIT_CLIENT_ID_{index}", f"id-{index}")
        monkeypatch.setenv(f"REDDIT_CLIENT_SECRET_{index}", f"secret-{index}")
        monkeypatch.setenv(f"REDDIT_USER_AGENT_{index}", f"agent-{index}")
    monkeypatch.delenv("REDDIT_CLIENT_ID", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_SECRET", raising=False)
    monkeypatch.setenv("UWP_REDDIT_SUBREDDITS", ",".join(names))
    monkeypatch.setitem(sys.modules, "praw", types.SimpleNamespace(Reddit=FakeReddit))

    worker = module.RedditCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    result = worker.execute({"payload": {"data": {"limit": 2}}})

    assert result == {
        "source": "reddit",
        "saved": 0,
        "subreddits": 20,
        "credential_clients": 3,
    }
    assert [len(client.requested) for client in created] == [7, 7, 6]
    assert created[0].requested == names[:7]
    assert created[1].requested == names[7:14]
    assert created[2].requested == names[14:]
    assert [client.kwargs["client_id"] for client in created] == ["id-1", "id-2", "id-3"]
    worker.shutdown()
    assert all(client.closed for client in created)


def test_reddit_worker_rejects_partial_three_client_configuration(monkeypatch):
    module = _load_worker(
        "plugins/workers/reddit_collector/worker.py",
        "test_reddit_partial_three_clients",
    )
    monkeypatch.setenv("REDDIT_CLIENT_ID_1", "id-1")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET_1", "secret-1")
    monkeypatch.delenv("REDDIT_CLIENT_ID_2", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_SECRET_2", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_ID_3", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_SECRET_3", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_ID", raising=False)
    monkeypatch.delenv("REDDIT_CLIENT_SECRET", raising=False)
    monkeypatch.setenv("UWP_REDDIT_SUBREDDITS", "testsub")

    worker = module.RedditCollectorWorker()
    import pytest
    with pytest.raises(RuntimeError, match="all three numbered Reddit credential sets"):
        worker.initialize({"storage": InMemoryStorage()})


def test_public_source_workers_are_explicitly_approved_for_runner_registration():
    import json

    approvals = json.loads(
        Path("config/registration-approvals.json").read_text(encoding="utf-8")
    )

    assert approvals["approved_worker_ids"] == [
        "hackernews_collector",
        "reddit_collector",
    ]



def test_runner_fails_closed_when_approved_reddit_worker_does_not_register():
    import pytest
    from scripts.run_runner_session import _require_approved_workers_registered

    registration = {
        "workers": {"hackernews_collector": {"status": "READY"}},
        "errors": [{
            "component": "worker",
            "id": "reddit_collector",
            "error": "Dependency not installed: praw",
        }],
    }

    with pytest.raises(RuntimeError, match="refusing partial collection: reddit_collector"):
        _require_approved_workers_registered(
            ["hackernews_collector", "reddit_collector"],
            registration,
        )


def test_runner_accepts_registration_when_all_approved_workers_are_ready():
    from scripts.run_runner_session import _require_approved_workers_registered

    registration = {
        "workers": {
            "hackernews_collector": {"status": "READY"},
            "reddit_collector": {"status": "READY"},
        },
        "errors": [],
    }

    _require_approved_workers_registered(
        ["hackernews_collector", "reddit_collector"],
        registration,
    )

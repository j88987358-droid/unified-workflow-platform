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
    assert ("monitor_item", "discourse", "meta.discourse.org", "812") in storage.data
    worker.shutdown()
    assert fake.closed is True



def test_discourse_persists_and_follows_server_pagination_url():
    module = _load_worker(
        "plugins/workers/discourse_collector/worker.py",
        "phase1_discourse_pagination_worker",
    )
    storage = InMemoryStorage()
    worker = module.DiscourseCollectorWorker()
    worker.initialize({"storage": storage})
    first = FakeSession({
        "topic_list": {
            "topics": [{
                "id": 813, "title": "First page topic",
                "slug": "first-page-topic",
                "created_at": "2026-12-31T12:00:00Z",
            }],
            "more_topics_url": "/latest?no_definitions=true&page=1",
        }
    })
    worker.session = first

    first_result = worker.execute({"payload": {"data": {"limit": 30}}})

    assert first.calls[0]["url"] == "https://meta.discourse.org/latest.json"
    assert first_result["next_page_url"] == (
        "https://meta.discourse.org/latest?no_definitions=true&page=1"
    )

    second = FakeSession({
        "topic_list": {
            "topics": [{
                "id": 812, "title": "Second page topic",
                "slug": "second-page-topic",
                "created_at": "2026-12-30T12:00:00Z",
            }],
            "more_topics_url": None,
        }
    })
    worker.session = second
    second_result = worker.execute({
        "payload": {"data": {
            "limit": 30,
            "cursor_floor": 1798718400,
            "continuation_url": first_result["next_page_url"],
        }}
    })

    assert second.calls[0]["url"] == (
        "https://meta.discourse.org/latest?no_definitions=true&page=1"
    )
    assert second.calls[0]["params"] is None
    assert second_result["next_page_url"] is None
    assert second_result["max_creation_date"] == 1798718400
    assert ("monitor_item", "discourse", "meta.discourse.org", "812") in storage.data
    worker.shutdown()


def test_discourse_rejects_cross_host_pagination_url():
    module = _load_worker(
        "plugins/workers/discourse_collector/worker.py",
        "phase1_discourse_unsafe_pagination_worker",
    )
    worker = module.DiscourseCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    worker.session = FakeSession({
        "topic_list": {
            "topics": [],
            "more_topics_url": "https://attacker.example/latest?page=2",
        }
    })

    import pytest
    with pytest.raises(RuntimeError, match="unsafe or unsupported"):
        worker.execute({"payload": {"data": {"limit": 30}}})
    worker.shutdown()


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
    assert ("monitor_item", "devto", "dev.to", "913") in storage.data
    worker.shutdown()
    assert fake.closed is True



def test_devto_uses_latest_feed_and_saved_timestamp_cursor():
    module = _load_worker(
        "plugins/workers/devto_collector/worker.py",
        "phase1_devto_cursor_worker",
    )
    storage = InMemoryStorage()
    worker = module.DevToCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession([
        {
            "id": 914, "title": "Older article",
            "url": "https://dev.to/public-user/older-article",
            "published_at": "2026-12-30T12:00:00Z",
            "user": {"username": "public-user"},
        },
        {
            "id": 915, "title": "New article",
            "url": "https://dev.to/public-user/new-article",
            "published_at": "2026-12-31T12:00:00Z",
            "user": {"username": "public-user"},
        },
    ])
    worker.session = fake

    result = worker.execute({
        "payload": {"data": {"limit": 100, "cursor": 1798675200}}
    })

    assert fake.calls[0]["url"] == "https://dev.to/api/articles/latest"
    assert fake.calls[0]["params"] == {"per_page": 100, "page": 1}
    assert result["requested"] == 2
    assert result["saved"] == 1
    assert ("monitor_item", "devto", "dev.to", "915") in storage.data
    assert ("monitor_item", "devto", "dev.to", "914") not in storage.data
    assert result["max_creation_date"] == 1798718400
    worker.shutdown()



def test_devto_timestamp_cursor_does_not_move_backwards_on_unchanged_feed():
    module = _load_worker(
        "plugins/workers/devto_collector/worker.py",
        "phase1_devto_cursor_floor_worker",
    )
    storage = InMemoryStorage()
    worker = module.DevToCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession([{
        "id": 916, "title": "Previously collected article",
        "url": "https://dev.to/public-user/previously-collected",
        "published_at": "2026-12-30T12:00:00Z",
        "user": {"username": "public-user"},
    }])
    worker.session = fake

    result = worker.execute({
        "payload": {"data": {
            "limit": 100, "cursor": 1798675080, "cursor_floor": 1798675200
        }}
    })

    assert result["saved"] == 0
    assert result["max_creation_date"] == 1798675200
    worker.shutdown()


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
    assert ("monitor_item", "lemmy", "lemmy.world", "automation", "714") in storage.data
    worker.shutdown()
    assert fake.closed is True



def test_lemmy_cursor_pagination_replays_opaque_cursor_and_keeps_timestamp_floor():
    module = _load_worker(
        "plugins/workers/lemmy_collector/worker.py",
        "phase1_lemmy_cursor_worker",
    )
    storage = InMemoryStorage()
    worker = module.LemmyCollectorWorker()
    worker.initialize({"storage": storage})
    opaque_cursor = "eyJpZCI6NzE0LCJ0cyI6MTc5ODcxODQwMH0="
    fake = FakeSession({
        "posts": [{
            "post": {
                "id": 713, "name": "Older page post",
                "published": "2026-12-30T12:00:00Z",
                "ap_id": "https://lemmy.world/post/713",
            },
            "creator": {"name": "public-user"},
            "community": {"name": "automation"},
        }],
        "next_page": "nextOpaqueCursor-unchanged",
    })
    worker.session = fake

    result = worker.execute({
        "payload": {"data": {
            "limit": 30,
            "page_cursor": opaque_cursor,
            "cursor_floor": 1798718400,
        }}
    })

    assert fake.calls[0]["params"]["page_cursor"] == opaque_cursor
    assert fake.calls[0]["params"]["sort"] == "New"
    assert result["next_page_cursor"] == "nextOpaqueCursor-unchanged"
    assert result["max_creation_date"] == 1798718400
    assert result["saved"] == 1
    assert ("monitor_item", "lemmy", "lemmy.world", "automation", "713") in storage.data
    worker.shutdown()


def test_lemmy_first_page_returns_cursor_for_scheduler_resume():
    module = _load_worker(
        "plugins/workers/lemmy_collector/worker.py",
        "phase1_lemmy_first_page_cursor_worker",
    )
    worker = module.LemmyCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    fake = FakeSession({"posts": [], "next_page": "firstPageNext"})
    worker.session = fake

    result = worker.execute({"payload": {"data": {"limit": 20}}})

    assert "page_cursor" not in fake.calls[0]["params"]
    assert result["next_page_cursor"] == "firstPageNext"
    worker.shutdown()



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
    assert ("monitor_item", "mastodon", "mastodon.social", "615") in storage.data
    worker.shutdown()
    assert fake.closed is True


def test_mastodon_poll_uses_saved_status_id_and_returns_next_status_cursor():
    module = _load_worker(
        "plugins/workers/mastodon_collector/worker.py",
        "phase1_mastodon_cursor_worker",
    )
    storage = InMemoryStorage()
    worker = module.MastodonCollectorWorker()
    worker.initialize({"storage": storage})
    fake = FakeSession([{
        "id": "616", "created_at": "2026-12-31T12:01:00Z",
        "url": "https://mastodon.social/@public-user/616",
        "content": "<p>New status</p>",
        "account": {"acct": "public-user"},
        "favourites_count": 1, "replies_count": 0,
        "tags": [], "visibility": "public",
    }])
    worker.session = fake

    result = worker.execute({
        "payload": {"data": {"limit": 10, "mode": "poll", "cursor": "615"}}
    })

    assert fake.calls[0]["params"]["since_id"] == "615"
    assert result["max_status_id"] == "616"
    assert result["max_creation_date"] is not None
    worker.shutdown()

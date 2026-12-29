"""Offline full-runtime E2E for all seven public source collectors.

HTTP, global/task leases and storage are deterministic mocks. No live API or
Google Sheets calls are made.
"""
from copy import deepcopy
from urllib.parse import urlparse

import pytest
import requests

from platform_core.runtime import ArchitectureRuntime
from platform_core.storage.memory_storage import InMemoryStorage


PAYLOADS = {
    "github": {
        "items": [{
            "repository_url": "https://api.github.com/repos/demo/project",
            "html_url": "https://github.com/demo/project/issues/17",
            "number": 17, "title": "Automate deployment", "body": "Public issue",
            "updated_at": "2026-12-28T10:00:00Z",
            "created_at": "2026-12-27T10:00:00Z",
            "labels": [{"name": "automation"}], "user": {"login": "alice"},
            "comments": 2, "state": "open", "locked": False,
        }],
        "total_count": 1, "incomplete_results": False,
    },
    "stackexchange": {
        "items": [{
            "question_id": 123, "creation_date": 1798452000,
            "link": "https://stackoverflow.com/questions/123/example",
            "title": "Automate a workflow", "owner": {"display_name": "Bob"},
            "score": 4, "answer_count": 1, "tags": ["python"],
            "last_activity_date": 1798452100, "is_answered": False,
            "view_count": 40,
        }],
        "backoff": 0, "quota_remaining": 9000, "quota_max": 10000,
    },
    "hackernews": {
        "hits": [{
            "objectID": "987654", "title": "Automation tools",
            "url": "https://example.com/story", "created_at_i": 1798452000,
            "author": "carol", "points": 12, "num_comments": 3,
        }],
        "nbPages": 1,
    },
    "discourse": {
        "topic_list": {"topics": [{
            "id": 44, "title": "Workflow automation", "slug": "workflow-automation",
            "created_at": "2026-12-28T10:00:00Z",
            "last_poster_username": "dave", "like_count": 3,
            "posts_count": 2, "category_id": 4, "reply_count": 1, "views": 20,
        }]}
    },
    "devto": [{
        "id": 55, "title": "Automation with Python",
        "url": "https://dev.to/example/automation",
        "published_at": "2026-12-28T10:00:00Z",
        "user": {"username": "erin"}, "positive_reactions_count": 8,
        "comments_count": 2, "tag_list": ["automation"],
        "reading_time_minutes": 4, "public_reactions_count": 8,
    }],
    "lemmy": {
        "posts": [{
            "post": {"id": 66, "name": "Open automation discussion",
                     "published": "2026-12-28T10:00:00Z",
                     "ap_id": "https://lemmy.world/post/66", "body": "Discussion",
                     "nsfw": False},
            "creator": {"name": "frank"},
            "community": {"id": 7, "name": "technology"},
            "counts": {"score": 5, "comments": 2},
        }]
    },
    "mastodon": [{
        "id": "777", "created_at": "2026-12-28T10:00:00Z",
        "url": "https://mastodon.social/@grace/777",
        "content": "<p>Public automation update</p>",
        "account": {"acct": "grace"}, "tags": [{"name": "automation"}],
        "favourites_count": 6, "replies_count": 1, "reblogs_count": 2,
        "language": "en", "visibility": "public",
    }],
}


class RuntimeStorage(InMemoryStorage):
    def __init__(self):
        super().__init__()
        self.fencing_context = None
        self.runner = None
        self.next_fencing_token = 0
        self.task_leases = {}
        self.records = {}
        self.analysis_records = {}

    def set_monitoring_fencing_context(self, owner, token):
        self.fencing_context = (owner, token)

    def clear_monitoring_fencing_context(self):
        self.fencing_context = None

    def _require_current_fence(self):
        if self.fencing_context is None or self.runner != self.fencing_context:
            raise RuntimeError("missing or stale global runner fence")

    def fenced_atomic_update_current(self, key, updater, max_retries=10):
        self._require_current_fence()
        updated = updater(deepcopy(self.get(key)))
        self.set(key, deepcopy(updated))
        return deepcopy(updated)

    def runner_lease_acquire(self, owner, lease_seconds=180):
        if self.runner is not None:
            return {"acquired": False}
        self.next_fencing_token += 1
        self.runner = (owner, self.next_fencing_token)
        return {"acquired": True, "fencing_token": self.next_fencing_token}

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        valid = self.runner == (owner, fencing_token)
        return {"renewed": valid, "valid": valid}

    def runner_lease_check(self, owner, fencing_token):
        return {"valid": self.runner == (owner, fencing_token)}

    def runner_lease_release(self, owner, fencing_token):
        if self.runner != (owner, fencing_token):
            raise RuntimeError("stale runner cannot release lease")
        self.runner = None
        return {"released": True}

    def lease_start(self, task_id, owner, lease_seconds=180):
        if task_id in self.task_leases:
            raise RuntimeError("task lease already held")
        self.task_leases[task_id] = owner
        return {"acquired": True}

    def lease_heartbeat(self, task_id, owner, lease_seconds=180):
        return {"renewed": self.task_leases.get(task_id) == owner}

    def lease_check(self, task_id, owner, lease_seconds=180):
        return {"valid": self.task_leases.get(task_id) == owner}

    def lease_release(self, task_id, owner, lease_seconds=180):
        if self.task_leases.get(task_id) == owner:
            self.task_leases.pop(task_id, None)
        return {"released": True}

    def monitor_upsert(self, record):
        self._require_current_fence()
        key = (record["source"], record["source_id"])
        inserted = key not in self.records
        self.records[key] = deepcopy(record)
        return {"inserted": inserted, "updated": not inserted}

    def monitor_analysis_upsert(self, record):
        self._require_current_fence()
        key = (record["source"], record["source_id"])
        inserted = key not in self.analysis_records
        self.analysis_records[key] = deepcopy(record)
        return {"inserted": inserted, "updated": not inserted}


class FakeResponse:
    status_code = 200
    headers = {}
    text = ""

    def __init__(self, payload, status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return deepcopy(self.payload)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class RoutingSession:
    instances = []
    status_overrides = {}

    def __init__(self):
        self.headers = {}
        self.calls = []
        self.mounts = []
        self.closed = False
        type(self).instances.append(self)

    def mount(self, prefix, adapter):
        self.mounts.append((prefix, adapter))

    def get(self, url, *args, **kwargs):
        self.calls.append((url, kwargs))
        host = urlparse(url).hostname
        if host == "api.github.com":
            payload = PAYLOADS["github"]
        elif host == "api.stackexchange.com":
            payload = PAYLOADS["stackexchange"]
        elif host == "hn.algolia.com":
            payload = PAYLOADS["hackernews"]
        elif host == "meta.discourse.org":
            payload = PAYLOADS["discourse"]
        elif host == "dev.to":
            payload = PAYLOADS["devto"]
        elif host == "lemmy.world":
            payload = PAYLOADS["lemmy"]
        elif host == "mastodon.social":
            payload = PAYLOADS["mastodon"]
        else:
            raise AssertionError(f"Unexpected outbound host: {host}")
        override = self.status_overrides.get(host)
        if override:
            status_code, headers = override
            return FakeResponse(payload, status_code=status_code, headers=headers)
        return FakeResponse(payload)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def mock_http_and_stream(monkeypatch):
    RoutingSession.instances = []
    monkeypatch.setattr(requests, "Session", RoutingSession)
    import plugins.workers.mastodon_collector.worker as mastodon
    def stream_unavailable(*args, **kwargs):
        raise OSError("mock stream disconnect")
    monkeypatch.setattr(mastodon, "create_connection", stream_unavailable)


def test_all_seven_sources_execute_through_runtime_and_persist_checkpoints():
    storage = RuntimeStorage()
    runtime = ArchitectureRuntime(storage=storage)
    runtime.initialize()
    try:
        expected_workers = {
            "github_issues_collector", "stackexchange_collector",
            "hackernews_collector", "discourse_collector",
            "devto_collector", "lemmy_collector", "mastodon_collector",
        }
        assert set(runtime.public_source_workers) == expected_workers

        first = runtime.run_once(max_tasks=7)

        assert len(first["source_dispatch_results"]) == 7
        assert len(first["execution_results"]["pending_results"]) == 7
        assert all(task["status"] == "SUCCESS"
                   for task in first["execution_results"]["pending_results"])
        assert len(storage.records) == 7
        assert {record["source"] for record in storage.records.values()} == {
            "github_issues", "stack_exchange", "hackernews",
            "discourse", "devto", "lemmy", "mastodon",
        }

        for source_id in runtime.public_source_scheduler.sources:
            state = runtime.public_source_scheduler.get_state(source_id)
            assert state.get("pending_task_id") is None
            assert state.get("last_status") == "SUCCESS", (source_id, state)
            assert state.get("last_request_count", 0) >= 1, (source_id, state)

        assert runtime.public_source_scheduler.get_state("hacker_news").get(
            "max_created_at_i"
        ) == 1798452000
        assert runtime.public_source_scheduler.get_state("mastodon").get(
            "last_status_id"
        ) == "777"

        hn_sessions = [
            session for session in RoutingSession.instances
            if any("hn.algolia.com" in call[0] for call in session.calls)
        ]
        assert len(hn_sessions) == 1
        assert all(
            adapter.max_retries.total == 0
            for _, adapter in hn_sessions[0].mounts
        )

        second = runtime.run_once(max_tasks=7)
        assert second["source_dispatch_results"] == []
        assert second["execution_results"]["pending_results"] == []
        assert len(storage.records) == 7
        assert storage.runner is None
        assert storage.fencing_context is None
    finally:
        runtime.shutdown()


def test_dispatch_reuses_existing_task_after_crash_before_pending_marker():
    from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler
    from platform_core.monitoring.public_source_task_dispatcher import PublicSourceTaskDispatcher
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager

    class FencedTestStorage(InMemoryStorage):
        def fenced_atomic_update_current(self, key, updater, max_retries=10):
            self.data[key] = updater(deepcopy(self.get(key)))
            return deepcopy(self.data[key])

    storage = FencedTestStorage()
    config = {"sources": [{
        "id": "demo", "enabled": True, "worker_id": "demo_worker",
        "target_interval_seconds": 60,
    }]}
    scheduler = PublicSourceScheduler(storage, config)
    tasks = PersistentTaskManager(storage)
    created = tasks.create_task(
        task_type="demo_worker",
        payload={"worker_id": "demo_worker",
                 "data": {"public_source_id": "demo"}},
    )

    class CrashOnceScheduler(PublicSourceScheduler):
        def mark_dispatched(self, source_id, task_id):
            raise RuntimeError("simulated crash after task creation")

    crashing = CrashOnceScheduler(storage, config)
    dispatcher = PublicSourceTaskDispatcher(crashing, tasks)
    with pytest.raises(RuntimeError, match="simulated crash"):
        dispatcher.dispatch_due()

    # The next run sees the orphaned active task and reuses it rather than
    # creating a duplicate task for the same source.
    recovered = PublicSourceTaskDispatcher(scheduler, tasks).dispatch_due()
    assert len(recovered) == 1
    assert recovered[0]["task_id"] == created["task_id"]
    assert recovered[0]["reused"] is True
    assert len(tasks.list_tasks()) == 1
    assert scheduler.get_state("demo")["pending_task_id"] == created["task_id"]



def test_runtime_persists_provider_rate_limit_backoff():
    class StackExchangeRateLimitSession(RoutingSession):
        status_overrides = {
            "api.stackexchange.com": (429, {"Retry-After": "180"})
        }

    storage = RuntimeStorage()
    runtime = ArchitectureRuntime(storage=storage)
    import time
    import requests as requests_module
    requests_module.Session = StackExchangeRateLimitSession
    runtime.initialize()
    try:
        result = runtime.run_once(max_tasks=7)
        assert len(result["source_dispatch_results"]) == 7
        state = runtime.public_source_scheduler.get_state("stack_exchange")
        assert state["last_status"] == "RATE_LIMITED"
        assert state["backoff_seconds"] >= 180
        assert state["last_request_count"] == 1
        from datetime import datetime, timezone
        next_poll = datetime.fromisoformat(state["next_poll_at"])
        assert next_poll.timestamp() >= time.time() + 170
        assert state.get("pending_task_id") is None
    finally:
        runtime.shutdown()

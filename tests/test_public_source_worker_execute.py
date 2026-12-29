"""Offline execution tests for all seven public-source collectors.

All HTTP responses and storage writes are mocked; this suite never contacts
external providers or the live Google Sheets backend.
"""
import importlib

import pytest


WORKERS = [
    ("github_issues_collector", "plugins.workers.github_issues_collector.worker",
     "GitHubIssuesCollectorWorker", {
         "items": [{
             "repository_url": "https://api.github.com/repos/example/project",
             "html_url": "https://github.com/example/project/issues/17",
             "number": 17, "title": "Automate deployment", "body": "Public issue",
             "updated_at": "2026-12-28T10:00:00Z",
             "created_at": "2026-12-27T10:00:00Z",
             "labels": [{"name": "automation"}], "user": {"login": "alice"},
             "comments": 2, "state": "open", "locked": False,
         }],
         "total_count": 1, "incomplete_results": False,
     }, {"payload": {"data": {"query": "automation"}}}),
    ("stackexchange_collector", "plugins.workers.stackexchange_collector.worker",
     "StackExchangeCollectorWorker", {
         "items": [{
             "question_id": 123, "creation_date": 1798452000,
             "link": "https://stackoverflow.com/questions/123/example",
             "title": "Automate a workflow", "owner": {"display_name": "Bob"},
             "score": 4, "answer_count": 1, "tags": ["python"],
             "last_activity_date": 1798452100, "is_answered": False,
             "view_count": 40,
         }],
         "backoff": 0, "quota_remaining": 9000, "quota_max": 10000,
     }, {"payload": {"data": {"query": "automation"}}}),
    ("hackernews_collector", "plugins.workers.hackernews_collector.worker",
     "HackerNewsCollectorWorker", {
         "hits": [{
             "objectID": "987654", "title": "Automation tools",
             "url": "https://example.com/story", "created_at_i": 1798452000,
             "author": "carol", "points": 12, "num_comments": 3,
         }],
         "nbPages": 1,
     }, {"payload": {"data": {"query": "automation"}}}),
    ("discourse_collector", "plugins.workers.discourse_collector.worker",
     "DiscourseCollectorWorker", {
         "topic_list": {"topics": [{
             "id": 44, "title": "Workflow automation", "slug": "workflow-automation",
             "created_at": "2026-12-28T10:00:00Z",
             "last_poster_username": "dave", "like_count": 3,
             "posts_count": 2, "category_id": 4, "reply_count": 1, "views": 20,
         }]}
     }, {"payload": {"data": {}}}),
    ("devto_collector", "plugins.workers.devto_collector.worker",
     "DevToCollectorWorker", [{
         "id": 55, "title": "Automation with Python",
         "url": "https://dev.to/example/automation",
         "published_at": "2026-12-28T10:00:00Z",
         "user": {"username": "erin"}, "positive_reactions_count": 8,
         "comments_count": 2, "tag_list": ["automation"],
         "reading_time_minutes": 4, "public_reactions_count": 8,
     }], {"payload": {"data": {}}}),
    ("lemmy_collector", "plugins.workers.lemmy_collector.worker",
     "LemmyCollectorWorker", {
         "posts": [{
             "post": {"id": 66, "name": "Open automation discussion",
                      "published": "2026-12-28T10:00:00Z",
                      "ap_id": "https://lemmy.world/post/66", "body": "Discussion",
                      "nsfw": False},
             "creator": {"name": "frank"},
             "community": {"id": 7, "name": "technology"},
             "counts": {"score": 5, "comments": 2},
         }]
     }, {"payload": {"data": {}}}),
    ("mastodon_collector", "plugins.workers.mastodon_collector.worker",
     "MastodonCollectorWorker", [{
         "id": "777", "created_at": "2026-12-28T10:00:00Z",
         "url": "https://mastodon.social/@grace/777",
         "content": "<p>Public automation update</p>",
         "account": {"acct": "grace"}, "tags": [{"name": "automation"}],
         "favourites_count": 6, "replies_count": 1, "reblogs_count": 2,
         "language": "en", "visibility": "public",
     }], {"payload": {"data": {"mode": "poll"}}}),
]


class StorageStub:
    def __init__(self):
        self.records = {}

    def monitor_upsert(self, record):
        key = (record["source"], record["source_id"])
        inserted = key not in self.records
        self.records[key] = dict(record)
        return {"inserted": inserted, "updated": not inserted}

    def monitor_analysis_upsert(self, record):
        return {"inserted": True}


class FakeResponse:
    status_code = 200
    headers = {}
    text = ""

    def __init__(self, payload, status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self.payload

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.headers = {}
        self.calls = []
        self.closed = False

    def update(self, values):
        self.headers.update(values)

    def get(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return self.response

    def mount(self, *args, **kwargs):
        pass

    def close(self):
        self.closed = True


@pytest.mark.parametrize(
    "worker_id,module_path,class_name,payload,task",
    WORKERS,
    ids=[entry[0] for entry in WORKERS],
)
def test_execute_collects_valid_records_and_deduplicates(
    monkeypatch, worker_id, module_path, class_name, payload, task
):
    module = importlib.import_module(module_path)
    storage = StorageStub()
    session = FakeSession(FakeResponse(payload))
    monkeypatch.setattr(module.requests, "Session", lambda: session)

    worker = getattr(module, class_name)()
    worker.initialize({"storage": storage})
    try:
        first = worker.execute(task)
        second = worker.execute(task)

        assert first["saved"] == 1, (worker_id, first)
        assert first["inserted_count"] == 1, (worker_id, first)
        assert second["saved"] == 1, (worker_id, second)
        assert second["duplicate_count"] == 1, (worker_id, second)
        assert len(storage.records) == 1
        record = next(iter(storage.records.values()))
        assert record["source_id"]
        assert record["title"]
        assert record["url"].startswith("https://")
        assert record["processing_status"] == "NEW"
        assert len(session.calls) == 2
    finally:
        worker.shutdown()


@pytest.mark.parametrize(
    "worker_id,module_path,class_name,task",
    [
        (entry[0], entry[1], entry[2], entry[4])
        for entry in WORKERS
        if entry[0] in {
            "stackexchange_collector", "discourse_collector",
            "devto_collector", "lemmy_collector", "mastodon_collector",
        }
    ],
    ids=[
        entry[0] for entry in WORKERS
        if entry[0] in {
            "stackexchange_collector", "discourse_collector",
            "devto_collector", "lemmy_collector", "mastodon_collector",
        }
    ],
)
def test_rate_limited_sources_return_backoff_without_writing(
    monkeypatch, worker_id, module_path, class_name, task
):
    module = importlib.import_module(module_path)
    storage = StorageStub()
    body = {"backoff": 7} if worker_id == "stackexchange_collector" else {}
    session = FakeSession(FakeResponse(body, 429, {"Retry-After": "9"}))
    monkeypatch.setattr(module.requests, "Session", lambda: session)

    worker = getattr(module, class_name)()
    worker.initialize({"storage": storage})
    try:
        result = worker.execute(task)
        assert result["poll_status"] == "RATE_LIMITED"
        assert result["request_count"] == 1
        assert result["backoff_seconds"] >= 0
        assert storage.records == {}
    finally:
        worker.shutdown()


def test_github_not_modified_response_is_handled_without_writes(monkeypatch):
    module = importlib.import_module("plugins.workers.github_issues_collector.worker")
    storage = StorageStub()
    session = FakeSession(FakeResponse({}, 304, {"ETag": '"fixture"'}))
    monkeypatch.setattr(module.requests, "Session", lambda: session)
    worker = module.GitHubIssuesCollectorWorker()
    worker.initialize({"storage": storage})
    try:
        result = worker.execute({"payload": {"data": {}}})
        assert result["not_modified"] is True
        assert result["status_code"] == 304
        assert storage.records == {}
    finally:
        worker.shutdown()

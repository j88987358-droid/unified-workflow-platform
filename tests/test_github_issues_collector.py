import importlib.util
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from platform_core.storage.memory_storage import InMemoryStorage


def _load_worker():
    path = Path("plugins/workers/github_issues_collector/worker.py")
    spec = importlib.util.spec_from_file_location("test_github_issues_worker", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeResponse:
    status_code = 200
    headers = {"ETag": '"issues-v1"', "Last-Modified": "Sat, 19 Dec 2026 00:00:00 GMT"}

    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.headers = {}
        self.calls = []

    def mount(self, *_):
        pass

    def get(self, url, headers, timeout):
        self.calls.append((url, headers, timeout))
        return FakeResponse(self.payload)

    def close(self):
        pass


def test_github_issues_worker_saves_public_issues_and_skips_pull_requests():
    module = _load_worker()
    worker = module.GitHubIssuesCollectorWorker()
    storage = InMemoryStorage()
    worker.initialize({"storage": storage})
    worker.session = FakeSession({"items": [
        {
            "number": 42,
            "title": "Automate repetitive reporting",
            "body": "Manual weekly spreadsheet work",
            "html_url": "https://github.com/example/project/issues/42",
            "repository_url": "https://api.github.com/repos/example/project",
            "created_at": "2026-12-18T10:00:00Z",
            "updated_at": "2026-12-19T10:00:00Z",
            "comments": 7,
            "labels": [{"name": "automation"}],
            "user": {"login": "contributor"},
        },
        {
            "number": 43,
            "title": "Pull request",
            "html_url": "https://github.com/example/project/pull/43",
            "repository_url": "https://api.github.com/repos/example/project",
            "pull_request": {"url": "https://api.github.com/repos/example/project/pulls/43"},
        },
    ], "incomplete_results": False})

    result = worker.execute({"payload": {"data": {"limit": 25}}})

    assert result["saved"] == 1
    assert result["inserted_count"] == 1
    assert result["skipped_pull_requests"] == 1
    assert result["request_count"] == 1
    assert result["etag"] == '"issues-v1"'
    record = storage.data[("monitor_item", "github_issues", "example/project#42")]
    assert record["title"] == "Automate repetitive reporting"
    assert record["author"] == "contributor"
    assert record["raw_payload"]["labels"] == ["automation"]
    url, _, timeout = worker.session.calls[0]
    params = parse_qs(urlparse(url).query)
    assert params["q"][0].endswith("is:issue")
    assert params["per_page"] == ["25"]
    assert params["page"] == ["1"]
    assert timeout == (10, 30)


def test_github_issues_worker_uses_since_as_date_and_one_request():
    module = _load_worker()
    worker = module.GitHubIssuesCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    worker.session = FakeSession({"items": [], "incomplete_results": False})

    worker.execute({"payload": {"data": {"since": "2026-12-18T11:59:00Z"}}})

    url = worker.session.calls[0][0]
    query = parse_qs(urlparse(url).query)["q"][0]
    assert "updated:>=2026-12-18" in query
    assert len(worker.session.calls) == 1


def test_github_issues_worker_returns_not_modified_without_advancing_cursor():
    module = _load_worker()
    worker = module.GitHubIssuesCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})

    class NotModified(FakeSession):
        def get(self, url, headers, timeout):
            class Response:
                status_code = 304
                headers = {"ETag": '"same"'}
                def raise_for_status(self):
                    raise AssertionError("304 must not raise")
            self.calls.append((url, headers, timeout))
            return Response()

    worker.session = NotModified({})
    result = worker.execute({"payload": {"data": {}}})
    assert result["not_modified"] is True
    assert result["saved"] == 0
    assert result["status_code"] == 304


def test_github_issues_worker_requires_shared_storage():
    import pytest
    module = _load_worker()
    with pytest.raises(RuntimeError, match="Shared storage"):
        module.GitHubIssuesCollectorWorker().initialize({})

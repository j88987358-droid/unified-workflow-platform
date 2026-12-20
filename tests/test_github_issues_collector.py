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


def test_github_issues_scheduler_avoids_shared_conditional_headers_across_pages():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from scripts.run_runner_session import _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    source = {
        "id": "github_issues",
        "worker_id": "github_issues_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
        "query": "is:issue automation",
    }
    scheduler.register_sources([source])
    scheduler.record_success(
        "github_issues",
        cursor=1797674400,
        etag='"etag-v1"',
        last_modified="Sat, 19 Dec 2026 10:00:00 GMT",
        now=datetime(2026, 12, 19, 10, 1, tzinfo=timezone.utc),
    )

    scheduled = _schedule_due_source_tasks(
        scheduler,
        manager,
        [source],
        {"github_issues_collector"},
        now=datetime(2026, 12, 19, 10, 2, tzinfo=timezone.utc),
    )
    task = manager.get_task(scheduled[0][1])
    data = task["payload"]["data"]

    assert data["query"] == "is:issue automation"
    assert "request_headers" not in data
    assert data["since"] == "2026-12-19T09:58:00Z"
    assert data["page"] == 1

def test_github_issues_success_persists_updated_cursor_and_validators():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {
        "id": "github_issues",
        "worker_id": "github_issues_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=now
    )
    task_id = scheduled[0][1]
    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "source": "github_issues",
        "saved": 2,
        "max_updated_at_epoch": 1797674400,
        "etag": '"etag-v2"',
        "last_modified": "Sat, 19 Dec 2026 10:00:00 GMT",
        "status_code": 200,
        "request_count": 1,
    }})

    _record_source_task_outcomes(scheduler, manager, now=now)

    state = scheduler.get("github_issues")
    assert state["last_cursor"] == 1797674400
    assert state["etag"] == '"etag-v2"'
    assert state["last_modified"] == "Sat, 19 Dec 2026 10:00:00 GMT"
    assert state["last_request_count"] == 1
    assert state["active_task_id"] is None


def test_github_issues_not_modified_does_not_advance_cursor():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.storage.memory_storage import InMemoryStorage
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {
        "id": "github_issues",
        "worker_id": "github_issues_collector",
        "target_interval_seconds": 60,
    }
    scheduler.register_sources([source])
    now = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    scheduler.record_success(
        "github_issues",
        cursor=1797674300,
        etag='"etag-v2"',
        now=now,
    )
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"},
        now=datetime(2026, 12, 19, 10, 1, tzinfo=timezone.utc)
    )
    task_id = scheduled[0][1]
    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "source": "github_issues",
        "not_modified": True,
        "status_code": 304,
        "request_count": 1,
    }})

    _record_source_task_outcomes(
        scheduler, manager,
        now=datetime(2026, 12, 19, 10, 1, tzinfo=timezone.utc)
    )

    state = scheduler.get("github_issues")
    assert state["last_cursor"] == 1797674300
    assert state["etag"] == '"etag-v2"'
    assert state["last_poll_status"] == 304
    assert state["last_request_count"] == 1
    assert state["active_task_id"] is None


def test_github_issues_worker_uses_persisted_page_and_timestamp_window():
    module = _load_worker()
    worker = module.GitHubIssuesCollectorWorker()
    worker.initialize({"storage": InMemoryStorage()})
    worker.session = FakeSession({
        "items": [{
            "number": 44,
            "title": "Page two issue",
            "body": "A second-page result",
            "html_url": "https://github.com/example/project/issues/44",
            "repository_url": "https://api.github.com/repos/example/project",
            "created_at": "2026-12-18T10:00:00Z",
            "updated_at": "2026-12-19T10:00:00Z",
            "comments": 0,
            "labels": [],
            "user": {"login": "contributor"},
        }],
        "total_count": 150,
        "incomplete_results": False,
    })

    result = worker.execute({"payload": {"data": {
        "limit": 30,
        "page": 2,
        "since": "2026-12-19T09:00:00Z",
        "scan_until": "2026-12-19T10:00:00Z",
    }}})

    params = parse_qs(urlparse(worker.session.calls[0][0]).query)
    query = params["q"][0]
    assert params["page"] == ["2"]
    assert "updated:>=2026-12-19T09:00:00+00:00" in query
    assert "updated:<=2026-12-19T10:00:00+00:00" in query
    assert result["page"] == 2
    assert result["scan_complete"] is True
    assert result["scan_since"] == "2026-12-19T09:00:00Z"
    assert result["scan_until"] == "2026-12-19T10:00:00Z"
    assert len(worker.session.calls) == 1


def test_github_issues_incomplete_page_persists_continuation_without_cursor_advance():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {
        "id": "github_issues",
        "worker_id": "github_issues_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    start = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    scheduler.record_success("github_issues", cursor=1797674300, now=start)
    due = start.replace(minute=1)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=due
    )
    task_id = scheduled[0][1]
    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "page": 1,
        "scan_since": "2026-12-19T09:58:00Z",
        "scan_until": "2026-12-19T10:01:00Z",
        "incomplete_results": True,
        "scan_complete": False,
        "total_count": 150,
        "requested": 30,
        "max_updated_at_epoch": 1797674400,
        "request_count": 1,
        "status_code": 200,
    }})

    _record_source_task_outcomes(scheduler, manager, now=due)
    state = scheduler.get("github_issues")
    assert state["last_cursor"] == 1797674300
    assert state["github_search_page"] == 1
    assert state["github_search_since"] == "2026-12-19T09:58:00Z"
    assert state["github_search_until"] == "2026-12-19T10:01:00Z"
    assert state["github_search_max_updated_at"] == 1797674400
    assert state["active_task_id"] is None

    next_due = due.replace(minute=2)
    scheduled_next = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=next_due
    )
    next_data = manager.get_task(scheduled_next[0][1])["payload"]["data"]
    assert next_data["page"] == 1
    assert next_data["since"] == "2026-12-19T09:58:00Z"
    assert next_data["scan_until"] == "2026-12-19T10:01:00Z"
    assert "request_headers" not in next_data



def test_github_issues_incomplete_search_results_retry_same_page_without_cursor_advance():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {
        "id": "github_issues",
        "worker_id": "github_issues_collector",
        "target_interval_seconds": 60,
        "overlap_window_seconds": 120,
    }
    scheduler.register_sources([source])
    start = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    original_cursor = 1797674300
    scheduler.record_success("github_issues", cursor=original_cursor, now=start)
    due = start.replace(minute=1)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=due
    )
    task_id = scheduled[0][1]
    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "page": 2,
        "scan_since": "2026-12-19T09:58:00Z",
        "scan_until": "2026-12-19T10:01:00Z",
        "incomplete_results": True,
        "scan_complete": False,
        "total_count": 150,
        "requested": 30,
        "max_updated_at_epoch": 1797674400,
        "request_count": 1,
        "status_code": 200,
    }})

    _record_source_task_outcomes(scheduler, manager, now=due)
    state = scheduler.get("github_issues")
    assert state["last_cursor"] == original_cursor
    assert state["github_search_page"] == 2
    assert state["github_search_since"] == "2026-12-19T09:58:00Z"
    assert state["github_search_until"] == "2026-12-19T10:01:00Z"
    assert state["github_search_max_updated_at"] == 1797674400
    assert state["active_task_id"] is None

    next_due = due.replace(minute=2)
    scheduled_next = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=next_due
    )
    next_data = manager.get_task(scheduled_next[0][1])["payload"]["data"]
    assert next_data["page"] == 2
    assert next_data["since"] == "2026-12-19T09:58:00Z"
    assert next_data["scan_until"] == "2026-12-19T10:01:00Z"


def test_github_issues_page_ten_splits_window_without_advancing_cursor():
    from datetime import datetime, timezone
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
    from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
    from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
    from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    manager = PersistentTaskManager(storage)
    lifecycle = TaskLifecycleManager(manager)
    source = {"id": "github_issues", "worker_id": "github_issues_collector", "target_interval_seconds": 60}
    scheduler.register_sources([source])
    start = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    scheduler.record_success("github_issues", cursor=1797674300, now=start)
    scheduler.record_pagination_progress(
        "github_issues", 10, "2026-12-19T09:00:00Z",
        "2026-12-19T10:00:00Z", max_updated_at_epoch=1797674400,
        now=start.replace(minute=1),
    )
    due = start.replace(minute=2)
    scheduled = _schedule_due_source_tasks(
        scheduler, manager, [source], {"github_issues_collector"}, now=due
    )
    task_id = scheduled[0][1]
    lifecycle.mark_running(task_id)
    lifecycle.mark_success(task_id, details={"result": {
        "page": 10,
        "scan_since": "2026-12-19T09:00:00Z",
        "scan_until": "2026-12-19T10:00:00Z",
        "incomplete_results": False,
        "scan_complete": False,
        "total_count": 1500,
        "requested": 100,
        "max_updated_at_epoch": 1797674400,
        "request_count": 1,
        "status_code": 200,
    }})

    _record_source_task_outcomes(scheduler, manager, now=due)
    state = scheduler.get("github_issues")
    assert state["last_cursor"] == 1797674300
    assert state["github_search_page"] == 1
    assert state["github_search_pending_windows"]
    assert state["github_search_since"] == state["github_search_pending_windows"][0]["since"]
    assert state["github_search_until"] == state["github_search_pending_windows"][0]["until"]
    assert len(state["github_search_pending_windows"]) == 2


def test_github_issues_incomplete_search_results_use_bounded_exponential_backoff():
    from datetime import datetime, timezone, timedelta
    from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState

    storage = InMemoryStorage()
    scheduler = PublicSourceSchedulerState(storage)
    start = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    scheduler.register_sources([{
        "id": "github_issues", "enabled": True, "target_interval_seconds": 60,
    }])

    state = scheduler.record_pagination_progress(
        "github_issues", 1, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        incomplete_retry=True, now=start,
    )
    assert state["github_search_incomplete_attempts"] == 1
    assert state["retry_after"] == (start + timedelta(seconds=60)).isoformat()
    assert scheduler.due_sources(start + timedelta(seconds=59)) == []
    assert scheduler.due_sources(start + timedelta(seconds=60)) == ["github_issues"]

    state = scheduler.record_pagination_progress(
        "github_issues", 1, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        incomplete_retry=True, now=start + timedelta(seconds=60),
    )
    assert state["github_search_incomplete_attempts"] == 2
    assert state["retry_after"] == (start + timedelta(seconds=180)).isoformat()
    assert scheduler.due_sources(start + timedelta(seconds=179)) == []
    assert scheduler.due_sources(start + timedelta(seconds=180)) == ["github_issues"]

    state = scheduler.record_pagination_progress(
        "github_issues", 1, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        incomplete_retry=True, now=start + timedelta(seconds=180),
    )
    assert state["github_search_incomplete_attempts"] == 3
    assert state["retry_after"] == (start + timedelta(seconds=420)).isoformat()

    state = scheduler.record_pagination_progress(
        "github_issues", 1, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        incomplete_retry=True, now=start + timedelta(seconds=420),
    )
    assert state["github_search_incomplete_attempts"] == 4
    assert state["retry_after"] == (start + timedelta(seconds=900)).isoformat()

    state = scheduler.record_pagination_progress(
        "github_issues", 1, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        incomplete_retry=True, now=start + timedelta(seconds=900),
    )
    assert state["github_search_incomplete_attempts"] == 5
    assert state["retry_after"] == (start + timedelta(seconds=1800)).isoformat()
    assert scheduler.due_sources(start + timedelta(seconds=1799)) == []
    assert scheduler.due_sources(start + timedelta(seconds=1800)) == ["github_issues"]

    state = scheduler.record_pagination_progress(
        "github_issues", 2, "2026-12-19T09:00:00Z", "2026-12-19T10:00:00Z",
        now=start + timedelta(seconds=1800),
    )
    assert state["github_search_incomplete_attempts"] == 0
    assert state["retry_after"] is None

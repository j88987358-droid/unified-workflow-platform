from contextlib import contextmanager

from platform_core.runtime import ArchitectureRuntime


def test_runtime_dispatches_sources_and_executes_under_one_global_lease():
    events = []

    class Engine:
        @contextmanager
        def _global_runner_scope(self):
            events.append("lease-enter")
            try:
                yield
            finally:
                events.append("lease-exit")

        def run_once(self, max_tasks=100):
            events.append(("execute", max_tasks))
            return {"pending_results": [], "retry_results": []}

    class Recovery:
        def recover_stale_tasks(self):
            events.append("recover")
            return []

    class Dispatcher:
        def reconcile_pending(self):
            events.append("reconcile")
            return []

        def dispatch_due(self, max_sources=7):
            events.append(("dispatch", max_sources))
            return [{"source_id": "github_issues", "task_id": "task-1"}]

    runtime = ArchitectureRuntime.__new__(ArchitectureRuntime)
    runtime.initialized = True
    runtime.execution_engine = Engine()
    runtime.recovery_controller = Recovery()
    runtime.public_source_dispatcher = Dispatcher()
    runtime._finalize_public_source_tasks = lambda: []

    result = runtime.run_once(max_tasks=4)

    assert result["source_dispatch_results"] == [
        {"source_id": "github_issues", "task_id": "task-1"}
    ]
    assert events == [
        "lease-enter",
        "recover",
        "reconcile",
        ("dispatch", 4),
        ("execute", 4),
        "reconcile",
        "lease-exit",
    ]


def test_runtime_finalizes_successful_source_task_and_persists_cursor():
    class Scheduler:
        sources = {
            "github_issues": {"target_interval_seconds": 60}
        }

        def __init__(self):
            self.recorded = []
            self.cleared = []

        def get_state(self, source_id):
            return {"pending_task_id": "task-1"}

        def record_poll_result(self, source_id, result):
            self.recorded.append((source_id, result))

        def clear_dispatch(self, source_id, task_id):
            self.cleared.append((source_id, task_id))

    class Tasks:
        def get_task(self, task_id):
            return {
                "task_id": task_id,
                "status": "SUCCESS",
                "history": [{
                    "details": {
                        "result": {
                            "request_count": 1,
                            "max_updated_at_epoch": 123,
                        }
                    }
                }],
            }

    runtime = ArchitectureRuntime.__new__(ArchitectureRuntime)
    runtime.public_source_scheduler = Scheduler()
    runtime.task_manager = Tasks()

    result = runtime._finalize_public_source_tasks()

    assert result == [{
        "source_id": "github_issues",
        "task_id": "task-1",
        "status": "SUCCESS",
    }]
    assert runtime.public_source_scheduler.recorded == [
        ("github_issues", {"request_count": 1, "max_updated_at_epoch": 123})
    ]
    assert runtime.public_source_scheduler.cleared == [
        ("github_issues", "task-1")
    ]


def test_runtime_initializes_all_seven_configured_workers_without_polling():
    from platform_core.storage.memory_storage import InMemoryStorage

    class SourceMemoryStorage(InMemoryStorage):
        def monitor_upsert(self, record):
            return {"inserted": True}

        def monitor_analysis_upsert(self, record):
            return {"inserted": True}

        def runner_lease_acquire(self, owner, lease_seconds=180):
            return {"acquired": True, "fencing_token": 1}

        def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
            return {"renewed": True, "valid": True}

        def runner_lease_check(self, owner, fencing_token):
            return {"valid": True}

        def runner_lease_release(self, owner, fencing_token):
            return {"released": True}

        def set_monitoring_fencing_context(self, owner, fencing_token):
            self.fencing_context = (owner, fencing_token)

        def clear_monitoring_fencing_context(self):
            self.fencing_context = None

        def fenced_atomic_update_current(self, key, updater, max_retries=10):
            if not getattr(self, "fencing_context", None):
                raise RuntimeError("fencing context required")
            updated = updater(self.get(key))
            self.set(key, updated)
            return updated

    runtime = ArchitectureRuntime(storage=SourceMemoryStorage())
    runtime.initialize()
    try:
        expected = {
            "github_issues_collector",
            "stackexchange_collector",
            "hackernews_collector",
            "discourse_collector",
            "devto_collector",
            "lemmy_collector",
            "mastodon_collector",
        }
        assert set(runtime.public_source_workers) == expected
        assert expected.issubset(set(runtime.worker_manager.workers))
        assert runtime.public_source_scheduler is not None
        assert runtime.public_source_dispatcher is not None
    finally:
        runtime.shutdown()


def test_default_in_memory_runtime_remains_usable_without_source_storage_capabilities():
    runtime = ArchitectureRuntime()
    runtime.initialize()
    try:
        assert runtime.public_source_workers == []
        assert runtime.public_source_scheduler is None
        assert runtime.public_source_dispatcher is None
    finally:
        runtime.shutdown()

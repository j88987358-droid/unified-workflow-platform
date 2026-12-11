from platform_core.runtime import ArchitectureRuntime
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.contracts.base_worker import BaseWorker


class DemoWorker(BaseWorker):

    name = "demo-worker"

    def initialize(self, context):
        self.initialized = True

    def execute(self, task):
        return {
            "received_task_id": task["task_id"],
            "received_payload": task["payload"],
            "success": True
        }

    def health_check(self):
        return True


def test_runtime_uses_persistent_task_manager():
    runtime = ArchitectureRuntime(
        storage=InMemoryStorage()
    )

    runtime.initialize()

    assert isinstance(
        runtime.task_manager,
        PersistentTaskManager
    )

    runtime.shutdown()


def test_runtime_register_submit_execute():
    runtime = ArchitectureRuntime(
        storage=InMemoryStorage()
    )

    runtime.initialize()

    try:
        runtime.register_worker(
            "demo_worker",
            DemoWorker()
        )

        task = runtime.submit_task(
            "demo_worker",
            payload={"message": "hello"},
            priority=1
        )

        assert task["status"] == "PENDING"

        result = runtime.execute_task(
            task["task_id"]
        )

        assert result["status"] == "SUCCESS"

        saved = runtime.task_manager.get_task(
            task["task_id"]
        )

        assert saved["status"] == "SUCCESS"
        assert saved["completed_at"]

        assert runtime.metrics["tasks_completed"] == 1

    finally:
        runtime.shutdown()


def test_runtime_preserves_legacy_initializer_mode():
    from platform_core.architecture_initializer import ArchitectureInitializer
    from platform_core.task_queue.task_manager import TaskManager

    components = ArchitectureInitializer().initialize()

    assert isinstance(
        components["task_manager"],
        TaskManager
    )


def test_runtime_requires_initialization():
    runtime = ArchitectureRuntime()

    try:
        runtime.submit_task("demo_worker")
        assert False
    except RuntimeError:
        pass


class PartiallyInitializedWorker(BaseWorker):

    name = "partially-initialized-worker"

    def __init__(self):
        self.cleaned_up = False

    def initialize(self, context):
        self.resource_open = True
        raise RuntimeError("worker initialization failed")

    def execute(self, task):
        raise AssertionError("worker must not execute after failed initialization")

    def health_check(self):
        return False

    def shutdown(self):
        self.cleaned_up = True


def test_runtime_cleans_up_worker_when_initialization_fails():
    runtime = ArchitectureRuntime(storage=InMemoryStorage())
    worker = PartiallyInitializedWorker()
    runtime.initialize()

    try:
        try:
            runtime.register_worker("partial_worker", worker)
            assert False, "worker initialization should fail"
        except RuntimeError as error:
            assert "worker initialization failed" in str(error)

        assert runtime.worker_manager.status["partial_worker"] == "ERROR"
    finally:
        runtime.shutdown()

    assert worker.cleaned_up is True
    assert runtime.worker_manager.status["partial_worker"] == "STOPPED"


class ExecutionFailingWorker(BaseWorker):

    name = "execution-failing-worker"

    def __init__(self):
        self.cleaned_up = False

    def initialize(self, context):
        self.resource_open = True

    def execute(self, task):
        raise RuntimeError("worker execution failed")

    def health_check(self):
        return True

    def shutdown(self):
        self.cleaned_up = True


def test_runtime_cleans_up_worker_when_execution_fails():
    runtime = ArchitectureRuntime(storage=InMemoryStorage())
    worker = ExecutionFailingWorker()
    runtime.initialize()

    try:
        runtime.register_worker("execution_failure_worker", worker)
        task = runtime.submit_task("execution_failure_worker", payload={"x": 1})

        result = runtime.execute_task(task["task_id"])

        assert result["status"] in {"FAILED", "RETRY", "DEAD_LETTER"}
        assert runtime.worker_manager.status["execution_failure_worker"] == "ERROR"
    finally:
        runtime.shutdown()

    assert worker.cleaned_up is True
    assert runtime.worker_manager.status["execution_failure_worker"] == "STOPPED"


def test_worker_manager_does_not_restart_error_worker_before_cleanup():
    from platform_core.plugin_system.worker_manager import WorkerManager

    worker = PartiallyInitializedWorker()
    manager = WorkerManager()
    manager.register("partial_worker", worker)

    try:
        manager.start("partial_worker")
        assert False, "initialization should fail"
    except RuntimeError as error:
        assert "worker initialization failed" in str(error)

    try:
        manager.start("partial_worker")
        assert False, "ERROR worker must not be restarted before cleanup"
    except RuntimeError as error:
        assert "stop it successfully before restarting" in str(error)

    assert worker.cleaned_up is False
    manager.stop("partial_worker")
    assert worker.cleaned_up is True
    assert manager.status["partial_worker"] == "STOPPED"



class RetryableShutdownWorker(BaseWorker):

    name = "retryable-shutdown-worker"

    def __init__(self):
        self.shutdown_attempts = 0
        self.cleaned_up = False

    def initialize(self, context):
        pass

    def execute(self, task):
        return {"success": True}

    def health_check(self):
        return True

    def shutdown(self):
        self.shutdown_attempts += 1
        if self.shutdown_attempts == 1:
            raise RuntimeError("temporary worker shutdown failure")
        self.cleaned_up = True


def test_runtime_retries_worker_cleanup_after_first_shutdown_failure():
    runtime = ArchitectureRuntime(storage=InMemoryStorage())
    worker = RetryableShutdownWorker()
    runtime.initialize()
    runtime.register_worker("retryable_shutdown_worker", worker)

    try:
        runtime.shutdown()
        assert False, "first shutdown should report worker cleanup failure"
    except RuntimeError as error:
        assert "temporary worker shutdown failure" in str(error)

    assert runtime.initialized is False
    assert runtime.runner_lease_manager is None
    assert runtime.worker_manager.status["retryable_shutdown_worker"] == "READY"
    assert worker.cleaned_up is False
    assert runtime.runner_session is not None

    # A second call must retry local worker cleanup without requiring the
    # already-released global lease or attempting to finalize shared session state.
    runtime.shutdown()

    assert worker.shutdown_attempts == 2
    assert worker.cleaned_up is True
    assert runtime.worker_manager.status["retryable_shutdown_worker"] == "STOPPED"
    assert runtime.runner_session is not None


def test_runtime_executes_persisted_task_checkpoints_session_and_finishes_cleanly():
    storage = InMemoryStorage()
    runtime = ArchitectureRuntime(storage=storage)
    runtime.initialize()

    try:
        runtime.register_worker("demo_worker", DemoWorker())
        task = runtime.submit_task(
            "demo_worker",
            payload={"message": "lifecycle-e2e"},
            priority=1,
        )

        result = runtime.run_once()

        saved = runtime.task_manager.get_task(task["task_id"])
        assert saved["status"] == "SUCCESS"
        assert result["handoff_required"] is False
        assert runtime.session_manager.get_state()["checkpoint"] == {
            "completed_tasks": 0,
            "failed_tasks": 0,
            "last_run_at": runtime.session_manager.get_state()["checkpoint"]["last_run_at"],
        }
        assert runtime._require_runner_lease() is None
    finally:
        runtime.shutdown()

    session_state = runtime.session_manager.get_state()
    assert session_state["status"] == "COMPLETED"
    assert runtime.runner_lease_manager is None

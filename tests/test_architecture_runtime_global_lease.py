from contextlib import contextmanager

from platform_core.runtime import ArchitectureRuntime
from platform_core.storage.memory_storage import InMemoryStorage


class LeaseCapableMemoryStorage(InMemoryStorage):
    def __init__(self):
        super().__init__()
        self.lease_calls = []

    def runner_lease_acquire(self, owner, lease_seconds=180):
        self.lease_calls.append(("acquire", owner))
        return {"acquired": True, "fencing_token": 1}

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        self.lease_calls.append(("heartbeat", owner))
        return {"renewed": True, "valid": True}

    def runner_lease_check(self, owner, fencing_token):
        self.lease_calls.append(("check", owner))
        return {"valid": True}

    def runner_lease_release(self, owner, fencing_token):
        self.lease_calls.append(("release", owner))
        return {"released": True}


def test_runtime_only_configures_global_lease_for_capable_storage():
    ordinary = ArchitectureRuntime(storage=InMemoryStorage())
    assert ordinary._supports_global_runner_lease() is False

    shared = ArchitectureRuntime(storage=LeaseCapableMemoryStorage())
    assert shared._supports_global_runner_lease() is True
    manager = shared._create_global_runner_lease_manager()
    assert manager.storage is shared.storage


def test_runtime_run_once_keeps_recovery_and_execution_in_one_global_scope():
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
            return ["executed"]

    class Recovery:
        def recover_stale_tasks(self):
            events.append("recover")
            return ["recovered"]

    runtime = ArchitectureRuntime.__new__(ArchitectureRuntime)
    runtime.initialized = True
    runtime.execution_engine = Engine()
    runtime.recovery_controller = Recovery()

    result = runtime.run_once(max_tasks=7)

    assert result == {
        "recovery_results": ["recovered"],
        "execution_results": ["executed"],
    }
    assert events == [
        "lease-enter",
        "recover",
        ("execute", 7),
        "lease-exit",
    ]

from platform_core.plugin_system.worker_registry import WorkerRegistry
from platform_core.plugin_system.worker_manager import WorkerManager
from platform_core.task_queue.task_manager import TaskManager
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.event_system.event_bus import EventBus


class ArchitectureInitializer:

    def initialize(self, task_storage=None, fencing_context=None, persistent_task_manager=True):
        registry = WorkerRegistry()
        manager = WorkerManager()

        if task_storage is not None and persistent_task_manager:
            tasks = PersistentTaskManager(task_storage, fencing_context=fencing_context)
        elif task_storage is not None:
            # Preserve the full task-manager interface for runtime controllers,
            # while keeping this direct-worker test queue process-local.
            tasks = PersistentTaskManager(InMemoryStorage())
        else:
            tasks = TaskManager()

        events = EventBus()

        registry.discover()

        return {
            "worker_registry": registry,
            "worker_manager": manager,
            "task_manager": tasks,
            "event_bus": events
        }

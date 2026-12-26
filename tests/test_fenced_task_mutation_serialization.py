import threading
import time
from concurrent.futures import ThreadPoolExecutor

from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager


class ContendedFencedStorage(InMemoryStorage):
    def __init__(self):
        super().__init__()
        self.active_fenced_writes = 0
        self.max_active_fenced_writes = 0
        self._counter_lock = threading.Lock()

    def fenced_atomic_update(self, key, updater, owner, fencing_token):
        # This test double models the storage method boundary and records
        # overlapping calls. Production cross-runner fencing remains covered
        # by the Apps Script storage and lease regression tests.
        with self._counter_lock:
            self.active_fenced_writes += 1
            self.max_active_fenced_writes = max(
                self.max_active_fenced_writes, self.active_fenced_writes
            )
        try:
            time.sleep(0.01)
            return self.atomic_update(key, updater)
        finally:
            with self._counter_lock:
                self.active_fenced_writes -= 1


def test_fenced_task_mutations_are_serialized_within_one_process():
    storage = ContendedFencedStorage()
    manager = PersistentTaskManager(storage, fencing_context=("runner-a", 1))
    storage.max_active_fenced_writes = 0

    with ThreadPoolExecutor(max_workers=8) as executor:
        tasks = list(executor.map(
            lambda index: manager.create_task(
                task_type="concurrency_probe",
                payload={"index": index},
                idempotency_key=f"concurrency-probe-{index}",
            ),
            range(24),
        ))

    assert len({task["task_id"] for task in tasks}) == 24
    assert len(manager.list_tasks()) == 24
    assert storage.max_active_fenced_writes == 1

"""Queue-backed regression coverage for the seven public-source workers.

These tests use the same PersistentTaskManager abstraction as runtime code but
an InMemoryStorage adapter. They verify queue persistence/reinitialization and
serial draining semantics without making live source API or Apps Script calls.
They do not prove cross-runner locking or Google Sheets durability.
"""
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager


SOURCE_WORKERS = (
    "github_issues_collector",
    "stackexchange_collector",
    "hackernews_collector",
    "discourse_collector",
    "devto_collector",
    "lemmy_collector",
    "mastodon_collector",
)


def test_seven_source_tasks_are_enqueued_once_and_survive_manager_restart():
    storage = InMemoryStorage()
    first_manager = PersistentTaskManager(storage)

    created = [
        first_manager.create_task(
            task_type=worker_id,
            payload={"worker_id": worker_id, "data": {"source": worker_id}},
            priority=index + 1,
            idempotency_key=f"source-tick:{worker_id}:001",
        )
        for index, worker_id in enumerate(SOURCE_WORKERS)
    ]

    # Re-submitting the same source tick must not create duplicate work.
    duplicate = first_manager.create_task(
        task_type=SOURCE_WORKERS[0],
        payload={"worker_id": SOURCE_WORKERS[0]},
        idempotency_key="source-tick:github_issues_collector:001",
    )
    assert duplicate["task_id"] == created[0]["task_id"]

    restarted_manager = PersistentTaskManager(storage)
    pending = restarted_manager.list_tasks(status="PENDING")

    assert len(pending) == len(SOURCE_WORKERS)
    assert {task["task_type"] for task in pending} == set(SOURCE_WORKERS)
    assert restarted_manager.get_task(created[-1]["task_id"])["status"] == "PENDING"


def test_queue_drain_processes_each_source_task_serially_in_priority_order():
    storage = InMemoryStorage()
    manager = PersistentTaskManager(storage)

    for index, worker_id in enumerate(SOURCE_WORKERS):
        manager.create_task(
            task_type=worker_id,
            payload={"worker_id": worker_id},
            priority=index + 1,
        )

    active = 0
    max_active = 0
    completed = []

    # Deliberately use a single consumer loop: no task is started until the
    # preceding task has been marked complete.
    while True:
        task = manager.get_next_pending_task()
        if task is None:
            break
        active += 1
        max_active = max(max_active, active)
        manager.update_status(task["task_id"], "RUNNING")
        manager.update_status(task["task_id"], "SUCCESS")
        completed.append(task["task_type"])
        active -= 1

    assert completed == list(SOURCE_WORKERS)
    assert max_active == 1
    assert manager.list_tasks(status="PENDING") == []
    assert manager.list_tasks(status="RUNNING") == []
    assert len(manager.list_tasks(status="SUCCESS")) == len(SOURCE_WORKERS)


def test_running_task_state_is_visible_after_manager_reinitialization():
    storage = InMemoryStorage()
    manager = PersistentTaskManager(storage)
    task = manager.create_task(
        task_type="stackexchange_collector",
        payload={"worker_id": "stackexchange_collector"},
    )
    manager.update_status(task["task_id"], "RUNNING")

    restarted_manager = PersistentTaskManager(storage)
    restored = restarted_manager.get_task(task["task_id"])

    assert restored is not None
    assert restored["status"] == "RUNNING"
    assert restored["task_type"] == "stackexchange_collector"

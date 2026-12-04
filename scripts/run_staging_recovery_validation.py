import json
import os
import sys
from datetime import datetime, timezone

from platform_core.storage.apps_script_storage import AppsScriptStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.recovery_controller import RecoveryController
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager


MANIFEST_KEY = "uwp:staging:recovery_validation:manifest"
TASK_TYPE = "staging.recovery_validation"
TASK_MARKER = "UWP_STAGING_RECOVERY_VALIDATION"


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True))


def build_storage():
    url = os.environ.get("STAGING_APPS_SCRIPT_URL", "")
    token = os.environ.get("STAGING_APPS_SCRIPT_TOKEN", "")
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are missing")
    storage = AppsScriptStorage(url=url, token=token)
    if not storage.health_check():
        raise RuntimeError("Staging Apps Script health check failed")
    return storage


def load_manifest(storage):
    manifest = storage.get(MANIFEST_KEY)
    if not isinstance(manifest, dict):
        raise RuntimeError("Staging validation manifest is missing or invalid")
    if manifest.get("marker") != TASK_MARKER:
        raise RuntimeError("Staging validation manifest marker mismatch")
    return manifest


def validate_task(task, validation_id):
    if not isinstance(task, dict):
        raise RuntimeError("Staging validation task is missing")
    payload = task.get("payload")
    if (
        task.get("task_type") != TASK_TYPE
        or not isinstance(payload, dict)
        or payload.get("marker") != TASK_MARKER
        or payload.get("validation_id") != validation_id
    ):
        raise RuntimeError("Refusing to touch a task without the staging validation marker")


def seed(storage, manager):
    if storage.get(MANIFEST_KEY) is not None:
        raise RuntimeError(
            "A staging validation manifest already exists; run recover/verify/cleanup "
            "for that validation before starting another seed"
        )

    from uuid import uuid4

    validation_id = str(uuid4())
    task = manager.create_task(
        task_type=TASK_TYPE,
        payload={"marker": TASK_MARKER, "validation_id": validation_id},
        priority=1,
        idempotency_key=f"uwp-staging-recovery-validation:{validation_id}",
    )
    task_id = task["task_id"]
    lifecycle = TaskLifecycleManager(manager)
    lifecycle.mark_running(task_id)

    old_timestamp = "2000-01-01T00:00:00+00:00"

    def age_only_this_task(data):
        target = data.get("tasks", {}).get(task_id)
        if target is None:
            raise RuntimeError("Seeded staging task disappeared")
        validate_task(target, validation_id)
        if target.get("status") != "RUNNING":
            raise RuntimeError("Seeded staging task is not RUNNING")
        target["started_at"] = old_timestamp
        target["updated_at"] = old_timestamp
        return target

    manager.mutate_tasks(age_only_this_task)
    storage.set(
        MANIFEST_KEY,
        {
            "marker": TASK_MARKER,
            "validation_id": validation_id,
            "task_id": task_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
        },
    )

    saved = manager.get_task(task_id)
    validate_task(saved, validation_id)
    if saved.get("status") != "RUNNING":
        raise RuntimeError("Seed verification failed: task is not RUNNING")
    log("staging_seed_completed", task_id=task_id, status=saved["status"])
    log("staging_next_step", stage="recover")


def recover(storage, manager):
    manifest = load_manifest(storage)
    task_id = manifest.get("task_id")
    validation_id = manifest.get("validation_id")
    task = manager.get_task(task_id)
    validate_task(task, validation_id)
    if task.get("status") != "RUNNING":
        raise RuntimeError(f"Expected RUNNING before recovery, found {task.get('status')}")

    lifecycle = TaskLifecycleManager(manager)
    retry = RetryController(
        manager,
        max_retries=3,
        base_delay_seconds=1,
        max_delay_seconds=10,
    )
    recovery = RecoveryController(
        manager,
        lifecycle,
        retry,
        stale_after_seconds=1,
        lease_storage=storage,
    )

    result = recovery.recover_task(task_id)
    if not isinstance(result, dict) or result.get("status") != "RETRY":
        raise RuntimeError("Staging recovery did not move the test task to RETRY")

    saved = manager.get_task(task_id)
    validate_task(saved, validation_id)
    if saved.get("retry_count") != 1 or not saved.get("next_retry_at"):
        raise RuntimeError("Staging retry metadata verification failed")

    log(
        "staging_recovery_completed",
        task_id=task_id,
        status=saved["status"],
        retry_count=saved["retry_count"],
    )
    log("staging_next_step", stage="verify")


def cleanup(storage, manager):
    manifest = load_manifest(storage)
    task_id = manifest.get("task_id")
    validation_id = manifest.get("validation_id")
    task = manager.get_task(task_id)

    if task is not None:
        validate_task(task, validation_id)
        deleted = manager.delete_task(task_id)
        if not deleted:
            raise RuntimeError("Could not delete the marked staging test task")

    storage.delete(MANIFEST_KEY)

    if manager.get_task(task_id) is not None or storage.get(MANIFEST_KEY) is not None:
        raise RuntimeError("Staging cleanup verification failed")

    log("staging_cleanup_completed", task_id=task_id)


def verify(storage, manager):
    manifest = load_manifest(storage)
    task_id = manifest.get("task_id")
    validation_id = manifest.get("validation_id")
    task = manager.get_task(task_id)
    validate_task(task, validation_id)

    if task.get("status") != "RETRY":
        raise RuntimeError(f"Expected RETRY after recovery, found {task.get('status')}")
    if task.get("retry_count") != 1 or not task.get("next_retry_at"):
        raise RuntimeError("Retry count or next_retry_at is missing")

    transitions = [
        (item.get("from_status"), item.get("to_status"))
        for item in task.get("history", [])
    ]
    if ("PENDING", "RUNNING") not in transitions:
        raise RuntimeError("RUNNING lifecycle transition was not persisted")
    if ("RUNNING", "FAILED") not in transitions:
        raise RuntimeError("FAILED lifecycle transition was not persisted")
    if ("FAILED", "RETRY") not in transitions:
        raise RuntimeError("RETRY lifecycle transition was not persisted")

    events = storage.get(RecoveryController.RECOVERY_STORAGE_KEY)
    if not isinstance(events, list):
        raise RuntimeError("Recovery event storage is missing")
    task_events = [event for event in events if event.get("task_id") == task_id]
    event_types = {event.get("event_type") for event in task_events}
    if not {"RECOVERY_STARTED", "RECOVERY_COMPLETED"}.issubset(event_types):
        raise RuntimeError("Recovery lifecycle events were not persisted")

    log(
        "staging_validation_passed",
        task_id=task_id,
        final_status=task["status"],
        retry_count=task["retry_count"],
        recovery_events=len(task_events),
    )
    cleanup(storage, manager)


def main():
    mode = os.environ.get("VALIDATION_MODE", "").strip().lower()
    if mode not in {"seed", "recover", "verify", "cleanup"}:
        raise RuntimeError("VALIDATION_MODE must be seed, recover, verify, or cleanup")

    storage = build_storage()
    manager = PersistentTaskManager(storage)

    if mode == "seed":
        seed(storage, manager)
    elif mode == "recover":
        recover(storage, manager)
    elif mode == "verify":
        verify(storage, manager)
    else:
        cleanup(storage, manager)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log("staging_validation_failed", error_type=type(exc).__name__, error=str(exc))
        sys.exit(1)

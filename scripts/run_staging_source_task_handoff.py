"""Two-run staging E2E: persist and execute one interrupted source task on successor."""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from uuid import uuid4

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.execution.lease_manager import ExecutionLeaseManager
from platform_core.execution.execution_engine import ExecutionEngine
from platform_core.plugin_system.worker_manager import WorkerManager
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.recovery_controller import RecoveryController
from platform_core.storage.apps_script_storage import AppsScriptStorage

PREFIX = "uwp:staging:source-task-handoff"
TASK_TYPE = "staging.source_task_handoff"


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True))


def build_storage():
    url = os.environ.get("STAGING_APPS_SCRIPT_URL", "")
    token = os.environ.get("STAGING_APPS_SCRIPT_TOKEN", "")
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")
    return storage


def acquire_runner(storage, stage, validation_id):
    owner = f"source-task-{stage}-{validation_id}"
    lease = RunnerLeaseManager(
        storage, lease_seconds=120, heartbeat_interval=30, owner=owner
    )
    lease.acquire()
    return owner, lease, lease.fencing_context()


def dispatch_successor(validation_id):
    ref = os.environ.get("UWP_RUNNER_REF", "work/p1-global-fencing-enforcement")
    result = subprocess.run(
        ["gh", "workflow", "run", "staging-source-task-queue-handoff-e2e.yml",
         "--ref", ref, "-f", "stage=successor",
         "-f", f"validation_id={validation_id}"],
        check=False, capture_output=True, text=True,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout or "unknown dispatch error").strip()
        raise RuntimeError(f"Successor dispatch failed: {detail[:400]}")
    log("successor_dispatched", validation_id=validation_id)


def first_stage(storage):
    validation_id = str(uuid4())
    namespace = f"{PREFIX}:{validation_id}"
    manifest_key = f"{namespace}:manifest"
    owner, lease, context = acquire_runner(storage, "first", validation_id)
    tasks = PersistentTaskManager(storage, fencing_context=context)
    lifecycle = TaskLifecycleManager(tasks)
    try:
        task = tasks.create_task(
            TASK_TYPE,
            payload={
                "worker_id": TASK_TYPE,
                "data": {
                    "validation_id": validation_id,
                    "checkpoint": {
                        "cursor": 1,
                        "total": 3,
                        "completed_ids": ["record-001"],
                    },
                },
            },
            idempotency_key=f"{PREFIX}:{validation_id}:idempotency",
        )
        lifecycle.mark_running(task["task_id"])
        # Simulate an interrupted process after durable progress was committed.
        def persist_interrupted_state(data):
            saved = data["tasks"][task["task_id"]]
            saved["started_at"] = "2000-01-01T00:00:00+00:00"
            saved["updated_at"] = "2000-01-01T00:00:00+00:00"
            saved["payload"]["data"]["checkpoint"] = {
                "cursor": 1, "total": 3, "completed_ids": ["record-001"]
            }
            return saved
        tasks.mutate_tasks(persist_interrupted_state)
        manifest = {
            "marker": "UWP_STAGING_SOURCE_TASK_HANDOFF",
            "validation_id": validation_id,
            "namespace": namespace,
            "task_id": task["task_id"],
            "idempotency_key": task["idempotency_key"],
            "first_fencing_token": context[1],
            "checkpoint": {
                "cursor": 1, "total": 3, "completed_ids": ["record-001"]
            },
        }
        storage.fenced_atomic_update(
            manifest_key, lambda _current: manifest, owner, context[1]
        )
        log("first_runner_task_checkpoint_persisted",
            validation_id=validation_id, task_id=task["task_id"],
            task_status="RUNNING", completed_records=1,
            fencing_token=context[1])
    finally:
        lease.release()
    dispatch_successor(validation_id)


class ResumableSourceWorker:
    def initialize(self, context):
        self.ready = True

    def health_check(self):
        return bool(getattr(self, "ready", False))

    def execute(self, task):
        data = task["payload"]["data"]
        checkpoint = data["checkpoint"]
        completed = list(checkpoint["completed_ids"])
        cursor = int(checkpoint["cursor"])
        total = int(checkpoint["total"])
        while cursor < total:
            completed.append(f"record-{cursor + 1:03d}")
            cursor += 1
        return {
            "validation_id": data["validation_id"],
            "completed_ids": completed,
            "processed_count": len(completed),
            "resumed_from_cursor": int(checkpoint["cursor"]),
        }

    def shutdown(self):
        self.ready = False


def successor_stage(storage, validation_id):
    if not validation_id:
        raise RuntimeError("Successor stage requires validation_id")
    namespace = f"{PREFIX}:{validation_id}"
    manifest_key = f"{namespace}:manifest"
    manifest = storage.get(manifest_key)
    if (not isinstance(manifest, dict)
            or manifest.get("marker") != "UWP_STAGING_SOURCE_TASK_HANDOFF"
            or manifest.get("validation_id") != validation_id
            or manifest.get("namespace") != namespace):
        raise RuntimeError("Source-task handoff manifest missing or invalid")

    owner, lease, context = acquire_runner(storage, "successor", validation_id)
    tasks = PersistentTaskManager(storage, fencing_context=context)
    lifecycle = TaskLifecycleManager(tasks)
    retry = RetryController(tasks, max_retries=2, base_delay_seconds=1)
    recovery = RecoveryController(
        task_manager=tasks, lifecycle_manager=lifecycle,
        retry_controller=retry, stale_after_seconds=1,
        lease_storage=storage,
    )
    worker_manager = WorkerManager()
    worker_manager.register(TASK_TYPE, ResumableSourceWorker())
    try:
        task_id = manifest["task_id"]
        task = tasks.get_task(task_id)
        if not task or task.get("status") != "RUNNING":
            raise RuntimeError("Persisted source task is not in expected RUNNING state")
        checkpoint = task["payload"]["data"]["checkpoint"]
        if checkpoint != manifest["checkpoint"]:
            raise RuntimeError("Successor did not restore exact persisted task checkpoint")
        if storage.lease_inspect(task_id).get("active") is not False:
            raise RuntimeError("Interrupted task unexpectedly still has an active execution lease")

        recovered = recovery.recover_task(task_id)
        if not recovered or recovered.get("status") != "RETRY":
            raise RuntimeError("Stale source task was not recovered to RETRY")
        # This E2E removes only the test task's backoff delay, not its retry state.
        tasks.mutate_tasks(lambda data: data["tasks"][task_id].update(
            {"next_retry_at": "2000-01-01T00:00:00+00:00"}
        ))
        engine = ExecutionEngine(
            task_manager=tasks, lifecycle_manager=lifecycle,
            retry_controller=retry, worker_manager=worker_manager,
            lease_manager_factory=lambda: ExecutionLeaseManager(
                storage, lease_seconds=120, heartbeat_interval=30,
                owner=f"source-task-exec-{validation_id}",
            ),
        )
        result = engine.execute_task(task_id)
        if result.get("status") != "SUCCESS":
            raise RuntimeError(f"Successor task execution did not succeed: {result}")
        output = result.get("result", {})
        expected_ids = ["record-001", "record-002", "record-003"]
        if output.get("completed_ids") != expected_ids:
            raise RuntimeError("Successor result has missing, duplicated, or reordered records")
        if output.get("resumed_from_cursor") != 1 or output.get("processed_count") != 3:
            raise RuntimeError("Successor did not continue from the persisted cursor")
        history = lifecycle.get_history(task_id)
        transitions = [entry["to_status"] for entry in history]
        if transitions != ["RUNNING", "FAILED", "RETRY", "RUNNING", "SUCCESS"]:
            raise RuntimeError(f"Unexpected source task lifecycle: {transitions}")

        log("source_task_successor_handoff_passed",
            validation_id=validation_id, task_id=task_id,
            task_status=result["status"], transitions=transitions,
            completed_ids=output["completed_ids"],
            resumed_from_cursor=output["resumed_from_cursor"],
            first_fencing_token=manifest["first_fencing_token"],
            successor_fencing_token=context[1],
            recovery_history_events=len(recovery.get_recovery_history(task_id)))
        # Delete only this uniquely identified test task and its manifest.
        if not tasks.delete_task(task_id):
            raise RuntimeError("Could not clean exact staging test task")
        # Recovery history is a shared collection; remove only events for this
        # uniquely identified test task and preserve every other task's events.
        storage.fenced_atomic_update(
            RecoveryController.RECOVERY_STORAGE_KEY,
            lambda events: [
                event for event in (events if isinstance(events, list) else [])
                if event.get("task_id") != task_id
            ],
            owner, context[1],
        )
        storage.fenced_atomic_update(manifest_key, lambda _current: None, owner, context[1])
        if (tasks.get_task(task_id) is not None
                or storage.get(manifest_key) is not None
                or any(event.get("task_id") == task_id
                       for event in recovery.get_recovery_history())):
            raise RuntimeError("Exact staging test cleanup verification failed")
        log("source_task_handoff_cleanup_passed", validation_id=validation_id)
    finally:
        for worker_id in list(worker_manager.workers):
            if worker_manager.status.get(worker_id) in {"READY", "ERROR"}:
                worker_manager.stop(worker_id)
        lease.release()


def main():
    stage = os.environ.get("UWP_STAGING_SOURCE_TASK_STAGE", "").strip().lower()
    validation_id = os.environ.get("UWP_STAGING_SOURCE_TASK_ID", "").strip()
    storage = build_storage()
    if stage == "first":
        if validation_id:
            raise RuntimeError("First stage must not receive validation_id")
        first_stage(storage)
    elif stage == "successor":
        successor_stage(storage, validation_id)
    else:
        raise RuntimeError("UWP_STAGING_SOURCE_TASK_STAGE must be first or successor")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log("source_task_handoff_failed", error_type=type(exc).__name__, error=str(exc))
        sys.exit(1)

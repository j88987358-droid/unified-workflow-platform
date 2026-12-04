"""Run a recovery-only pass and dispatch the bounded runner when work remains.

This watchdog never executes worker tasks. It acquires the same global runner
lease as the production runner, repairs stale tasks, releases the lease, and
only then requests a normal runner session.
"""

import os
import sys

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.apps_script_storage import AppsScriptStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.recovery_controller import RecoveryController
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from scripts.run_runner_session import _dispatch_successor


def _task_status_counts(task_manager):
    statuses = ("PENDING", "RUNNING", "SUCCESS", "FAILED", "RETRY", "DEAD_LETTER")
    return {
        status.lower(): len(task_manager.list_tasks(status=status))
        for status in statuses
    }


def _has_resumable_work(counts):
    # A RUNNING task may still have a valid task-level lease (for example,
    # work owned outside this runner). RecoveryController deliberately leaves
    # it untouched. Do not dispatch a successor just because it remains RUNNING;
    # only PENDING/RETRY work is immediately executable by the next session.
    return any(counts.get(status, 0) for status in ("pending", "retry"))


def _build_storage():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError(
            "Production storage configuration is incomplete: "
            "GOOGLE_APPS_SCRIPT_URL and GOOGLE_APPS_SCRIPT_TOKEN are required."
        )
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Production Apps Script storage is unavailable.")
    return storage


def run_watchdog(storage=None, lease_manager_factory=None, dispatch=None):
    """Recover stale tasks without running workers; dispatch only after unlock."""
    storage = storage if storage is not None else _build_storage()
    stale_after_seconds = int(
        os.environ.get("UWP_RECOVERY_STALE_AFTER_SECONDS", "900")
    )
    if stale_after_seconds <= 0:
        raise ValueError("UWP_RECOVERY_STALE_AFTER_SECONDS must be positive")

    make_lease_manager = lease_manager_factory or (
        lambda: RunnerLeaseManager(
            storage=storage,
            lease_seconds=180,
            heartbeat_interval=60,
        )
    )
    runner_lease = make_lease_manager()

    try:
        runner_lease.acquire()
    except RuntimeError as exc:
        if "Another runner currently holds the global runner lease" in str(exc):
            print("recovery_watchdog_skipped reason=runner_lease_held")
            return {
                "skipped": True,
                "reason": "runner_lease_held",
                "recovered_count": 0,
                "successor_requested": False,
            }
        raise

    try:
        task_manager = PersistentTaskManager(storage)
        lifecycle = TaskLifecycleManager(task_manager)
        retry_controller = RetryController(task_manager)
        recovery = RecoveryController(
            task_manager=task_manager,
            lifecycle_manager=lifecycle,
            retry_controller=retry_controller,
            stale_after_seconds=stale_after_seconds,
            lease_storage=storage,
        )

        recovered = recovery.recover_stale_tasks()
        runner_lease.check()
        counts = _task_status_counts(task_manager)
        resumable_work = _has_resumable_work(counts)
        print(
            f"recovery_watchdog_recovered={len(recovered)} "
            f"task_status_counts={counts} "
            f"resumable_work={str(resumable_work).lower()}"
        )
    finally:
        # The successor must never be dispatched while this watchdog owns the
        # global lease. The production workflow shares the same GitHub
        # concurrency group and will wait for this job to finish.
        runner_lease.release()

    dispatch_output = None
    if resumable_work:
        dispatch_fn = dispatch or _dispatch_successor
        dispatch_output = dispatch_fn()

    return {
        "skipped": False,
        "recovered_count": len(recovered),
        "task_status_counts": counts,
        "successor_requested": resumable_work,
        "dispatch_output": dispatch_output,
    }


if __name__ == "__main__":
    try:
        result = run_watchdog()
        print(
            "recovery_watchdog_completed "
            f"skipped={result['skipped']} "
            f"successor_requested={result['successor_requested']}"
        )
    except Exception as exc:
        print(f"recovery_watchdog_failed: {type(exc).__name__}", file=sys.stderr)
        raise

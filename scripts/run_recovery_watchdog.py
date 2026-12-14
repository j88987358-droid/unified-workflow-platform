"""Run a recovery-only pass and dispatch the bounded runner when work remains.

This watchdog never executes worker tasks. It acquires the same global runner
lease as the production runner, repairs stale tasks, releases the lease, and
only then requests a normal runner session.
"""

import os
import sys
from datetime import datetime, timezone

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


def _has_pending_session_handoff(storage, counts):
    """Recognize an explicitly pending session when task creation never began.

    A HANDOFF_PENDING session can be left by initialization failure before
    collection tasks are seeded. Only use this fallback when no RUNNING task
    remains; active or unverified task leases must not trigger a successor.
    """
    if counts.get("running", 0):
        return False
    state = storage.get("runner_session:state")
    return (
        isinstance(state, dict)
        and state.get("status") == "HANDOFF_PENDING"
        and state.get("queue_pending") is True
    )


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



def run_watchdog_dry_run(storage=None, now=None):
    """Read-only inspection: never acquires leases, mutates tasks, or dispatches."""
    storage = storage if storage is not None else _build_storage()
    stale_after_seconds = int(
        os.environ.get("UWP_RECOVERY_STALE_AFTER_SECONDS", "900")
    )
    if stale_after_seconds <= 0:
        raise ValueError("UWP_RECOVERY_STALE_AFTER_SECONDS must be positive")

    state = storage.get(PersistentTaskManager.STORAGE_KEY)
    if not isinstance(state, dict):
        state = {}
    raw_tasks = state.get("tasks", {})
    tasks = list(raw_tasks.values()) if isinstance(raw_tasks, dict) else []
    counts = {
        status.lower(): sum(
            1 for task in tasks
            if isinstance(task, dict) and task.get("status") == status
        )
        for status in ("PENDING", "RUNNING", "SUCCESS", "FAILED", "RETRY", "DEAD_LETTER")
    }

    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
    current_time = current_time.astimezone(timezone.utc)

    stale_candidates = 0
    active_or_unverified_leases = 0
    for task in tasks:
        if not isinstance(task, dict) or task.get("status") != "RUNNING":
            continue
        task_id = task.get("task_id")
        try:
            lease = storage.lease_inspect(task_id)
        except Exception:
            lease = None
        # Fail closed: unknown/malformed lease state is treated as active.
        if (
            not isinstance(lease, dict)
            or lease.get("success") is not True
            or not isinstance(lease.get("active"), bool)
            or lease.get("active") is True
        ):
            active_or_unverified_leases += 1
            continue

        raw_started = task.get("started_at") or task.get("updated_at")
        try:
            started = datetime.fromisoformat(
                str(raw_started).replace("Z", "+00:00")
            )
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            started = started.astimezone(timezone.utc)
        except (TypeError, ValueError):
            continue
        if (current_time - started).total_seconds() >= stale_after_seconds:
            stale_candidates += 1

    report = {
        "mode": "dry_run",
        "read_only": True,
        "task_status_counts": counts,
        "stale_recovery_candidates": stale_candidates,
        "active_or_unverified_running_leases": active_or_unverified_leases,
        "successor_requested": False,
        "mutations_performed": False,
    }
    print(
        "recovery_watchdog_dry_run "
        f"task_status_counts={counts} "
        f"stale_recovery_candidates={stale_candidates} "
        f"active_or_unverified_running_leases={active_or_unverified_leases} "
        "mutations_performed=false successor_requested=false"
    )
    return report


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
        production_mode = (
            os.environ.get("UWP_STORAGE_MODE", "").strip().lower()
            in {"production", "apps_script"}
            or storage.__class__.__name__ == "AppsScriptStorage"
        )
        supports_fencing = callable(
            getattr(storage, "fenced_atomic_update", None)
        )
        if production_mode and not supports_fencing:
            raise RuntimeError(
                "Production task storage lacks server-enforced runner fencing"
            )

        # Bind every recovery task-state mutation to the global runner lease.
        # Local in-memory tests retain their process-local behavior; production
        # storage must enforce this context server-side.
        fencing_context = (
            runner_lease.fencing_context() if supports_fencing else None
        )
        task_manager = PersistentTaskManager(
            storage,
            fencing_context=fencing_context,
        )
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
        pending_session_handoff = _has_pending_session_handoff(storage, counts)
        resumable_work = _has_resumable_work(counts) or pending_session_handoff
        print(
            f"recovery_watchdog_recovered={len(recovered)} "
            f"task_status_counts={counts} "
            f"pending_session_handoff={str(pending_session_handoff).lower()} "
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


def main():
    """Run read-only inspection by default; require an explicit opt-in to recover."""
    mode = os.environ.get("UWP_RECOVERY_MODE", "dry_run").strip().lower()
    if mode == "dry_run":
        result = run_watchdog_dry_run()
        print(
            "recovery_watchdog_completed "
            f"mode={result['mode']} "
            f"stale_recovery_candidates={result['stale_recovery_candidates']}"
        )
        return result
    if mode != "recover":
        raise ValueError("UWP_RECOVERY_MODE must be dry_run or recover")
    if os.environ.get("UWP_RECOVERY_APPROVED", "").strip().lower() != "true":
        raise RuntimeError(
            "Mutating recovery is disabled: set UWP_RECOVERY_APPROVED=true "
            "through an explicitly approved workflow invocation."
        )
    result = run_watchdog()
    print(
        "recovery_watchdog_completed "
        f"mode=recover recovered_count={result.get('recovered_count', 0)} "
        f"successor_requested={str(result.get('successor_requested', False)).lower()}"
    )
    return result


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"recovery_watchdog_failed: {type(exc).__name__}", file=sys.stderr)
        raise

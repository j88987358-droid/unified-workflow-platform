"""Run one bounded platform session and request a successor when work remains."""
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

from platform_core.runtime import ArchitectureRuntime
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar


def _pending_work(task_manager):
    return bool(
        task_manager.list_tasks(status="PENDING")
        or task_manager.list_tasks(status="RETRY")
        or task_manager.list_tasks(status="RUNNING")
    )


def _dispatch_successor():
    workflow = os.environ.get("UWP_RUNNER_WORKFLOW", "phase-a-runner-session.yml")
    ref = os.environ.get("UWP_RUNNER_REF", "work/phase-a-rca-01-hybrid-leases")
    command = ["gh", "workflow", "run", workflow, "--ref", ref, "-f", "reason=handoff"]
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "unknown dispatch error").strip()
        raise RuntimeError(
            "Successor dispatch failed. The queue remains persisted for the "
            f"scheduled recovery run. Details: {detail[:500]}"
        )
    return result.stdout.strip()


def _ensure_collector_tasks(task_manager, registered_worker_ids):
    """Create at most one hourly collection task per approved worker."""
    bucket = datetime.now(timezone.utc).strftime("%Y%m%d%H")
    created = []
    for worker_id in sorted(registered_worker_ids):
        task = task_manager.create_task(
            task_type=worker_id,
            payload={"worker_id": worker_id, "data": {"limit": 30}},
            priority=5,
            idempotency_key=f"scheduled-collector:{worker_id}:{bucket}",
        )
        created.append(task["task_id"])
    return created


def run_session():
    runtime = ArchitectureRuntime.from_environment()
    successor_needed = False
    dispatch_output = None
    try:
        runtime.initialize()
        registrar = AutomaticRegistrar(runtime)
        registration = registrar.register_all(
            context={
                "storage": runtime.task_storage,
                "github_run_id": os.environ.get("GITHUB_RUN_ID"),
                "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            }
        )

        # Seed an hourly collection task for every approved and successfully
        # registered worker. Idempotency prevents duplicate tasks on retries.
        _ensure_collector_tasks(
            runtime.task_manager,
            registration["workers"].keys(),
        )

        while True:
            pending_before = _pending_work(runtime.task_manager)
            if pending_before and registration["worker_count"] == 0:
                raise RuntimeError(
                    "Persistent tasks exist but no approved worker is registered."
                )

            result = runtime.run_once()
            if result.get("handoff_required"):
                successor_needed = _pending_work(runtime.task_manager)
                break

            pending_after = _pending_work(runtime.task_manager)
            if not pending_after:
                break

            execution = result.get("execution_results") or {}
            pending_results = execution.get("pending_results", [])
            retry_results = execution.get("retry_results", [])
            if (
                not pending_results and not retry_results
            ) or (
                pending_results
                and all(item.get("status") == "LEASE_UNAVAILABLE" for item in pending_results)
            ):
                time.sleep(15)

    finally:
        runtime.shutdown()

    if successor_needed:
        dispatch_output = _dispatch_successor()
    return {"successor_requested": successor_needed, "dispatch_output": dispatch_output}


if __name__ == "__main__":
    try:
        result = run_session()
        print(f"runner_session_completed successor_requested={result['successor_requested']}")
        if result["dispatch_output"]:
            print(result["dispatch_output"])
    except Exception as exc:
        print(f"runner_session_failed: {exc}", file=sys.stderr)
        raise

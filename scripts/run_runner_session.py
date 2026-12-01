"""Run one bounded platform session and request a successor when work remains.

The global Apps Script runner lease is the single-writer authority. GitHub
Actions concurrency is a second guard, not the durable queue.
"""

import os
import subprocess
import sys
import time

from platform_core.runtime import ArchitectureRuntime
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar


def _pending_work(task_manager):
    return bool(
        task_manager.list_tasks(status="PENDING")
        or task_manager.list_tasks(status="RETRY")
    )


def _dispatch_successor():
    workflow = os.environ.get(
        "UWP_RUNNER_WORKFLOW",
        "phase-a-runner-session.yml",
    )
    ref = os.environ.get(
        "UWP_RUNNER_REF",
        "work/phase-a-rca-01-hybrid-leases",
    )
    command = [
        "gh",
        "workflow",
        "run",
        workflow,
        "--ref",
        ref,
        "-f",
        "reason=handoff",
    ]
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "unknown dispatch error").strip()
        raise RuntimeError(
            "Successor dispatch failed. The queue remains persisted for the "
            f"scheduled recovery run. Details: {detail[:500]}"
        )
    return result.stdout.strip()


def run_session():
    runtime = ArchitectureRuntime.from_environment()
    successor_needed = False
    dispatch_output = None
    try:
        runtime.initialize()
        registrar = AutomaticRegistrar(runtime)
        registration = registrar.register_all(
            context={
                "github_run_id": os.environ.get("GITHUB_RUN_ID"),
                "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            }
        )

        while True:
            pending_before = _pending_work(runtime.task_manager)
            if pending_before and registration["worker_count"] == 0:
                raise RuntimeError(
                    "Persistent tasks exist but no approved worker is registered. "
                    "Add and approve the required worker plugin before processing."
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
                not pending_results
                and not retry_results
            ) or (
                pending_results
                and all(
                    item.get("status") == "LEASE_UNAVAILABLE"
                    for item in pending_results
                )
            ):
                # Avoid hammering the shared Sheets lock when retries are not
                # due yet or another execution lease is temporarily held.
                time.sleep(15)

    finally:
        runtime.shutdown()

    if successor_needed:
        dispatch_output = _dispatch_successor()
    return {
        "successor_requested": successor_needed,
        "dispatch_output": dispatch_output,
    }


if __name__ == "__main__":
    try:
        result = run_session()
        print(
            "runner_session_completed "
            f"successor_requested={result['successor_requested']}"
        )
        if result["dispatch_output"]:
            print(result["dispatch_output"])
    except Exception as exc:
        print(f"runner_session_failed: {exc}", file=sys.stderr)
        raise

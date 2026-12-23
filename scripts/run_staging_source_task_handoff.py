"""Two-run staging E2E: persist a real public-source task for a successor runner."""
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.runtime import ArchitectureRuntime
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from scripts.run_runner_session import _record_source_task_outcomes, _schedule_due_source_tasks

BRANCH = "work/full-runner-lifecycle-staging-e2e"
SOURCE_ID = "github_issues"
WORKER_ID = "github_issues_collector"


def _require_staging():
    source_ref = os.environ.get("UWP_SOURCE_REF") or os.environ.get("GITHUB_REF")
    if source_ref != f"refs/heads/{BRANCH}":
        raise RuntimeError("Source-task handoff E2E is restricted to its isolated staging branch")
    if os.environ.get("UWP_STORAGE_MODE") != "production":
        raise RuntimeError("Shared Apps Script staging storage is required")
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token or not re.match(
        r"^https://script\.google\.com/macros/(?:s/[^/]+|u/\d+/s/[^/]+)/exec$", url
    ):
        raise RuntimeError("Valid staging Apps Script credentials are required")


def _fenced_replace(storage, key, value, owner, token):
    storage.fenced_atomic_update(key, lambda _current: value, owner, token)


def _dispatch_successor(probe_id, parent_run_id):
    workflow = "staging-source-task-handoff-e2e.yml"
    ref = os.environ.get("GITHUB_REF_NAME", BRANCH)
    command = [
        "gh", "workflow", "run", workflow, "--ref", ref,
        "-f", "phase=successor",
        "-f", f"probe_id={probe_id}",
        "-f", f"parent_run_id={parent_run_id}",
    ]
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "unknown dispatch error").strip()
        raise RuntimeError(f"Successor workflow dispatch failed: {detail[:400]}")
    print("staging_source_task_handoff_successor_dispatch=REQUESTED")
    print(f"staging_source_task_handoff_dispatch_output={(result.stdout or '').strip()}")


def main():
    _require_staging()
    phase = os.environ.get("UWP_HANDOFF_PHASE", "").strip()
    run_id = os.environ.get("GITHUB_RUN_ID", "").strip()
    parent_run_id = os.environ.get("UWP_HANDOFF_PARENT_RUN_ID", "").strip()
    probe_id = os.environ.get("UWP_HANDOFF_PROBE_ID", "").strip()
    if phase not in {"parent", "successor"} or not run_id:
        raise RuntimeError("Valid handoff phase and GitHub run ID are required")
    if phase == "parent":
        probe_id = f"source-task-{run_id}"
    elif not parent_run_id:
        raise RuntimeError("Successor phase requires its parent run ID")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", probe_id):
        raise RuntimeError("Invalid staging probe ID")

    runtime = ArchitectureRuntime.from_environment()
    registrar = None
    approval_path = None
    initialized = False
    source_scheduler = None
    task_key = "task_queue:tasks"
    scheduler_key = PublicSourceSchedulerState.STORAGE_KEY
    record_key = f"uwp:staging:source-task-handoff:{probe_id}"
    record = None
    completed = False
    try:
        runtime.initialize()
        initialized = True
        runtime._require_runner_lease()
        storage = runtime.task_storage
        owner, fencing_token = runtime.runner_lease_manager.fencing_context()

        if phase == "parent":
            task_state = storage.get(task_key) or {"tasks": {}, "idempotency": {}}
            if not isinstance(task_state, dict) or not isinstance(task_state.get("tasks", {}), dict):
                raise RuntimeError("Staging task queue has an invalid structure")
            scheduler_state = storage.get(scheduler_key) or {}
            if not isinstance(scheduler_state, dict):
                raise RuntimeError("Staging scheduler state is not a dictionary")
            original_source_state = scheduler_state.get(SOURCE_ID)
            if original_source_state and original_source_state.get("active_task_id"):
                raise RuntimeError(
                    "GitHub Issues already has an active scheduler task; refusing to interfere"
                )
            record = {
                "probe_id": probe_id,
                "parent_run_id": run_id,
                "parent_generation": (runtime.session_manager.get_state() or {}).get("generation"),
                "phase": "parent_preparing",
                "original_source_state": original_source_state,
                "source_id": SOURCE_ID,
            }
            storage.fenced_atomic_update(
                record_key, lambda _current: record, owner, fencing_token
            )
        else:
            record = storage.get(record_key)
            if not isinstance(record, dict) or record.get("phase") != "parent_handoff_pending":
                raise RuntimeError("Parent handoff record is missing or not ready")
            if record.get("parent_run_id") != parent_run_id:
                raise RuntimeError("Parent run ID does not match the persisted handoff record")

        approval = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".json", delete=False)
        approval_path = Path(approval.name)
        with approval:
            json.dump({"approved_plugin_ids": [], "approved_worker_ids": [WORKER_ID]}, approval)
        registrar = AutomaticRegistrar(runtime, approval_file=str(approval_path))
        registration = registrar.register_all(context={
            "storage": storage,
            "github_run_id": run_id,
            "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT", "1"),
        })
        if WORKER_ID not in registration.get("workers", {}) or registration.get("error_count"):
            raise RuntimeError(f"Temporary worker registration failed: {registration.get('errors')}")

        source = {
            "id": SOURCE_ID,
            "name": "Staging GitHub Issues task handoff",
            "enabled": True,
            "worker_id": WORKER_ID,
            "target_interval_seconds": 3600,
            "max_items_per_poll": 5,
            "overlap_window_seconds": 120,
        }
        source_scheduler = PublicSourceSchedulerState(
            storage, fencing_context=(owner, fencing_token)
        )

        if phase == "parent":
            # Make only this source immediately due, preserving every other
            # source and refusing to replace an active GitHub Issues task.
            def make_probe_due(current):
                state = current if isinstance(current, dict) else {}
                item = dict(state.get(SOURCE_ID) or {})
                if item.get("active_task_id"):
                    raise RuntimeError("GitHub Issues acquired an active task before probe scheduling")
                item["next_due_at"] = None
                item["retry_after"] = None
                state[SOURCE_ID] = item
                return state
            storage.fenced_atomic_update(scheduler_key, make_probe_due, owner, fencing_token)
            source_scheduler.register_sources([source])
            scheduled = _schedule_due_source_tasks(
                source_scheduler, runtime.task_manager, [source], {WORKER_ID}
            )
            if len(scheduled) != 1 or scheduled[0][0] != SOURCE_ID:
                raise RuntimeError(f"Expected one GitHub Issues task, got {scheduled}")
            task_id = scheduled[0][1]
            task = runtime.task_manager.get_task(task_id)
            if not task or task.get("status") != "PENDING":
                raise RuntimeError("Parent did not persist a pending source task")
            record.update({
                "phase": "parent_handoff_pending",
                "task_id": task_id,
                "task_snapshot": task,
                "scheduler_snapshot": source_scheduler.get(SOURCE_ID),
            })
            storage.fenced_atomic_update(
                record_key, lambda _current: record, owner, fencing_token
            )
            runtime.session_manager.checkpoint(runtime.runner_lease_manager.owner, {
                "handoff_type": "public_source_task",
                "probe_id": probe_id,
                "source_id": SOURCE_ID,
                "task_id": task_id,
                "task_type": task.get("task_type"),
                "task_payload": task.get("payload"),
                "scheduler_active_task_id": source_scheduler.get(SOURCE_ID).get("active_task_id"),
                "scheduler_cursor": source_scheduler.get(SOURCE_ID).get("last_cursor"),
            })
            print("staging_source_task_handoff_parent_status=PASS")
            print(f"staging_source_task_handoff_task_id={task_id}")
            print("staging_source_task_handoff_task_persisted=true")
            print("staging_source_task_handoff_task_status=PENDING")
            print("staging_source_task_handoff_scheduler_link_persisted=true")
            registrar.shutdown()
            registrar = None
            runtime.shutdown()
            initialized = False
            _dispatch_successor(probe_id, run_id)
            completed = True
            return

        # Successor: the same task record and scheduler link must survive a new runner.
        task_id = record.get("task_id")
        task = runtime.task_manager.get_task(task_id)
        task_snapshot = record.get("task_snapshot")
        task_snapshot_diff_fields = []
        if isinstance(task, dict) and isinstance(task_snapshot, dict):
            task_snapshot_diff_fields = sorted(
                key for key in (set(task) | set(task_snapshot))
                if task.get(key) != task_snapshot.get(key)
            )
        print(f"staging_source_task_handoff_task_found={isinstance(task, dict)}")
        print(f"staging_source_task_handoff_task_status={(task or {}).get('status') if isinstance(task, dict) else None}")
        print(f"staging_source_task_handoff_task_id_match={isinstance(task, dict) and task.get('task_id', task_id) == task_id}")
        print(f"staging_source_task_handoff_task_snapshot_match={task == task_snapshot}")
        print(f"staging_source_task_handoff_task_snapshot_diff_fields={','.join(task_snapshot_diff_fields) or 'none'}")
        if task != task_snapshot or not task or task.get("status") != "PENDING":
            failed_checks = []
            if not task:
                failed_checks.append("task_missing")
            if task and task.get("status") != "PENDING":
                failed_checks.append("task_status")
            if task != task_snapshot:
                failed_checks.append("task_snapshot")
            raise RuntimeError(
                "Successor could not restore exact pending source task: " + ",".join(failed_checks)
            )
        scheduler_item = source_scheduler.get(SOURCE_ID)
        if scheduler_item.get("active_task_id") != task_id:
            raise RuntimeError("Successor scheduler active_task_id does not match the task")
        session = runtime.session_manager.get_state() or {}
        checkpoint = session.get("checkpoint") or {}
        expected_generation = int(record.get("parent_generation") or 0) + 1
        checkpoint_checks = {
            "generation": session.get("generation") == expected_generation,
            "handoff_type": checkpoint.get("handoff_type") == "public_source_task",
            "task_id": checkpoint.get("task_id") == task_id,
            "task_payload": checkpoint.get("task_payload") == task.get("payload"),
        }
        print(f"staging_source_task_handoff_checkpoint_expected_generation={expected_generation}")
        print(f"staging_source_task_handoff_checkpoint_actual_generation={session.get('generation')}")
        print(f"staging_source_task_handoff_checkpoint_handoff_type={checkpoint.get('handoff_type')}")
        print(f"staging_source_task_handoff_checkpoint_task_id_match={checkpoint_checks['task_id']}")
        print(f"staging_source_task_handoff_checkpoint_payload_match={checkpoint_checks['task_payload']}")
        print(f"staging_source_task_handoff_checkpoint_generation_match={checkpoint_checks['generation']}")
        print(f"staging_source_task_handoff_checkpoint_type_match={checkpoint_checks['handoff_type']}")
        if not all(checkpoint_checks.values()):
            failed_checks = [name for name, passed in checkpoint_checks.items() if not passed]
            raise RuntimeError(
                "Successor source-task checkpoint validation failed: " + ",".join(failed_checks)
            )

        execution = runtime.execute_task(task_id)
        finished_task = runtime.task_manager.get_task(task_id)
        result = (finished_task or {}).get("result") or {}
        if (
            execution.get("status") != "SUCCESS"
            or not finished_task
            or finished_task.get("status") != "SUCCESS"
            or result.get("request_count") != 1
            or int(result.get("saved") or 0) < 1
        ):
            raise RuntimeError(f"Successor source task execution failed: {finished_task}")
        _record_source_task_outcomes(
            source_scheduler, runtime.task_manager, [(SOURCE_ID, task_id)]
        )
        final_scheduler = source_scheduler.get(SOURCE_ID)
        if final_scheduler.get("last_task_id") != task_id or final_scheduler.get("active_task_id") is not None:
            raise RuntimeError("Successor did not reconcile scheduler state after task completion")

        # Remove only this probe task and restore only its source scheduler entry.
        # All pre-existing tasks and all other source states remain untouched.
        if not runtime.task_manager.delete_task(task_id):
            raise RuntimeError("Could not remove the completed staging probe task")

        def restore_probe_source(current):
            state = current if isinstance(current, dict) else {}
            original = record.get("original_source_state")
            if original is None:
                state.pop(SOURCE_ID, None)
            else:
                state[SOURCE_ID] = original
            return state

        storage.fenced_atomic_update(
            scheduler_key, restore_probe_source, owner, fencing_token
        )
        storage.fenced_atomic_update(record_key, lambda _current: None, owner, fencing_token)
        print("staging_source_task_handoff_successor_status=PASS")
        print(f"staging_source_task_handoff_task_id={task_id}")
        print("staging_source_task_handoff_checkpoint_restored=true")
        print("staging_source_task_handoff_generation_validated=true")
        print("staging_source_task_handoff_source_task_executed=true")
        print(f"staging_source_task_handoff_requests={result.get('request_count')}")
        print(f"staging_source_task_handoff_saved={result.get('saved')}")
        print("staging_source_task_handoff_scheduler_reconciled=true")
        print("staging_source_task_handoff_staging_cleanup=true")
        completed = True
    finally:
        if registrar is not None:
            registrar.shutdown()
        if approval_path is not None:
            approval_path.unlink(missing_ok=True)
        if initialized:
            runtime.shutdown()
        if not completed:
            print(f"staging_source_task_handoff_status=INCOMPLETE phase={phase} probe_id={probe_id}", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"staging_source_task_handoff_status=FAIL error_type={type(exc).__name__} detail={str(exc)[:500]}",
            file=sys.stderr,
        )
        raise

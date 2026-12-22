"""Staging E2E for one-at-a-time GitHub Issues + Stack Exchange source polling."""
# Integration-branch guard permits this isolated lifecycle staging validation.
import json
import os
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.runtime import ArchitectureRuntime
from scripts.run_runner_session import (
    _record_source_task_outcomes,
    _schedule_due_source_tasks,
)


def main():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    if not re.match(
        r"^https://script\.google\.com/macros/(?:s/[^/]+|u/\d+/s/[^/]+)/exec$",
        url,
    ):
        raise RuntimeError("Refusing non-standard Apps Script deployment URL")
    allowed_refs = {
        "refs/heads/work/stackexchange-worker-p1",
        "refs/heads/work/full-runner-lifecycle-staging-e2e",
    }
    if os.environ.get("UWP_SOURCE_REF") not in allowed_refs:
        raise RuntimeError("Combined source E2E must run from an approved isolated feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    validation_id = f"{run_id}-{attempt}"
    runtime = ArchitectureRuntime.from_environment()
    registrar = None
    temp_path = None
    runtime_started = False
    scheduler = None
    task_ids = []
    original_scheduler_state = None
    fence_owner = None
    fence_token = None

    sources = [
        {
            "id": "github_issues",
            "name": "Staging GitHub Issues sequential probe",
            "enabled": True,
            "worker_id": "github_issues_collector",
            "target_interval_seconds": 3600,
            "max_items_per_poll": 5,
            "overlap_window_seconds": 120,
        },
        {
            "id": "stack_exchange",
            "name": "Staging Stack Exchange sequential probe",
            "enabled": True,
            "worker_id": "stackexchange_collector",
            "target_interval_seconds": 120,
            "max_items_per_poll": 5,
            "site": "stackoverflow",
            "query": "automation workflow",
            "tags": ["automation", "workflow"],
            "overlap_window_seconds": 120,
        },
    ]

    try:
        runtime.initialize()
        runtime_started = True
        runtime._require_runner_lease()
        queue_counts = {
            status: len(runtime.task_manager.list_tasks(status=status))
            for status in ("PENDING", "RETRY", "RUNNING")
        }
        if any(queue_counts.values()):
            # Read-only diagnostics: expose task identity/type/timestamps only.
            # Never print payloads or mutate/clear pre-existing queue entries.
            blocked_tasks = []
            for status in ("PENDING", "RETRY", "RUNNING"):
                for task in runtime.task_manager.list_tasks(status=status):
                    blocked_tasks.append({
                        "task_id": task.get("task_id"),
                        "task_type": task.get("task_type"),
                        "status": task.get("status"),
                        "created_at": task.get("created_at"),
                        "updated_at": task.get("updated_at"),
                    })
            print(f"staging_combined_sources_e2e_existing_queue_tasks={json.dumps(blocked_tasks, sort_keys=True)}")
            raise RuntimeError(f"Staging runner probe requires an idle task queue: {queue_counts}")

        lease = runtime.runner_lease_manager
        fence_owner, fence_token = lease.fencing_context()
        temp = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".json", delete=False
        )
        temp_path = Path(temp.name)
        with temp:
            json.dump({
                "approved_plugin_ids": [],
                "approved_worker_ids": [
                    "github_issues_collector",
                    "stackexchange_collector",
                ],
            }, temp)

        registrar = AutomaticRegistrar(runtime, approval_file=str(temp_path))
        registration = registrar.register_all(context={
            "storage": runtime.task_storage,
            "github_run_id": run_id,
            "github_run_attempt": attempt,
        })
        required = {"github_issues_collector", "stackexchange_collector"}
        missing = sorted(required - set(registration.get("workers", {})))
        if missing or registration.get("error_count"):
            raise RuntimeError(
                f"Temporary staging registration failed: missing={missing}, "
                f"errors={registration.get('errors')}"
            )

        scheduler = __import__(
            "platform_core.monitoring.public_source_scheduler_state",
            fromlist=["PublicSourceSchedulerState"],
        ).PublicSourceSchedulerState(
            runtime.task_storage,
            fencing_context=(fence_owner, fence_token),
        )
        original_scheduler_state = runtime.task_storage.get(scheduler.STORAGE_KEY) or {}
        scheduler.register_sources(sources)
        registered_workers = set(registration["workers"])
        base_time = datetime.now(timezone.utc)

        first = _schedule_due_source_tasks(
            scheduler, runtime.task_manager, sources, registered_workers, now=base_time
        )
        if len(first) != 1 or first[0][0] != "github_issues":
            raise RuntimeError(f"Expected GitHub Issues as the first single queued source: {first}")
        task_ids.append(first[0][1])
        first_task = runtime.task_manager.get_task(first[0][1])
        first_execution = runtime.execute_task(first[0][1])
        first_completed = runtime.task_manager.get_task(first[0][1])
        first_result = (first_completed or {}).get("result") or {}
        if (
            first_execution.get("status") != "SUCCESS"
            or first_completed.get("status") != "SUCCESS"
            or first_result.get("request_count") != 1
            or int(first_result.get("saved") or 0) < 1
        ):
            raise RuntimeError(
                "GitHub Issues staging poll did not complete exactly one request "
                f"with at least one saved public issue: task={first_completed}"
            )
        _record_source_task_outcomes(
            scheduler,
            runtime.task_manager,
            first,
            now=base_time + timedelta(seconds=1),
        )
        if scheduler.get("github_issues").get("active_task_id") is not None:
            raise RuntimeError("GitHub Issues task was not reconciled before next source")

        second = _schedule_due_source_tasks(
            scheduler,
            runtime.task_manager,
            sources,
            registered_workers,
            now=base_time + timedelta(seconds=2),
        )
        if len(second) != 1 or second[0][0] != "stack_exchange":
            raise RuntimeError(f"Expected Stack Exchange only after GitHub Issues completed: {second}")
        task_ids.append(second[0][1])
        second_execution = runtime.execute_task(second[0][1])
        second_completed = runtime.task_manager.get_task(second[0][1])
        second_result = (second_completed or {}).get("result") or {}
        if (
            second_execution.get("status") != "SUCCESS"
            or second_completed.get("status") != "SUCCESS"
            or second_result.get("request_count") != 1
            or int(second_result.get("saved") or 0) < 1
        ):
            raise RuntimeError(
                "Stack Exchange staging poll did not complete exactly one request "
                f"with at least one saved public question: task={second_completed}"
            )
        _record_source_task_outcomes(
            scheduler,
            runtime.task_manager,
            second,
            now=base_time + timedelta(seconds=3),
        )

        state = runtime.task_storage.get(scheduler.STORAGE_KEY) or {}
        for source_id, expected_task_id in (
            ("github_issues", task_ids[0]),
            ("stack_exchange", task_ids[1]),
        ):
            saved = state.get(source_id) or {}
            if saved.get("last_task_id") != expected_task_id:
                raise RuntimeError(f"{source_id} scheduler task ID did not persist")
            if saved.get("last_request_count") != 1:
                raise RuntimeError(f"{source_id} did not persist exactly one request")
            if saved.get("active_task_id") is not None:
                raise RuntimeError(f"{source_id} retained an active task after completion")

        lease.check()
        print("staging_combined_sources_e2e_status=PASS")
        print(f"staging_combined_sources_e2e_validation_id={validation_id}")
        print("staging_combined_sources_e2e_temporary_approval_only=true")
        print("staging_combined_sources_e2e_github_issues_first=true")
        print("staging_combined_sources_e2e_stack_exchange_second=true")
        print("staging_combined_sources_e2e_no_overlapping_source_tasks=true")
        print(f"staging_combined_sources_e2e_github_requests={first_result.get('request_count')}")
        print(f"staging_combined_sources_e2e_github_saved={first_result.get('saved')}")
        print(f"staging_combined_sources_e2e_stackexchange_requests={second_result.get('request_count')}")
        print(f"staging_combined_sources_e2e_stackexchange_saved={second_result.get('saved')}")
        print("staging_combined_sources_e2e_scheduler_readback=true")
        print("staging_combined_sources_e2e_storage_target=STAGING")
    finally:
        if scheduler is not None and original_scheduler_state is not None and fence_owner and fence_token:
            runtime.task_storage.fenced_atomic_update(
                scheduler.STORAGE_KEY,
                lambda _current: original_scheduler_state,
                fence_owner,
                fence_token,
            )
        for task_id in task_ids:
            if runtime.task_manager is not None:
                runtime.task_manager.delete_task(task_id)
        if registrar is not None:
            registrar.shutdown()
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        if runtime_started:
            runtime.shutdown()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"staging_combined_sources_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

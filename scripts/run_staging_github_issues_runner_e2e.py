"""Exercise the real runner registration -> scheduler -> execution path in staging."""
import json
import os
import re
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.runtime import ArchitectureRuntime
from scripts.run_runner_session import _schedule_due_source_tasks


def main():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    if not re.match(
        r"^https://script\\.google\\.com/macros/(?:s/[^/]+|u/\\d+/s/[^/]+)/exec$",
        url,
    ):
        raise RuntimeError("Refusing non-standard Apps Script deployment URL")
    if os.environ.get("UWP_SOURCE_REF") != "refs/heads/work/github-issues-worker-p1":
        raise RuntimeError("Runner integration E2E must run from the worker feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    validation_id = f"{run_id}-{attempt}"
    probe_source_id = f"staging_gh_issues_{run_id}_{attempt}"
    runtime = ArchitectureRuntime.from_environment()
    registrar = None
    scheduler = None
    task_id = None
    runtime_started = False
    registration_file = None
    fence_owner = None
    fence_token = None

    try:
        runtime.initialize()
        runtime_started = True
        runtime._require_runner_lease()

        # Never run this staging probe over an existing production-style queue.
        queue_counts = {
            status: len(runtime.task_manager.list_tasks(status=status))
            for status in ("PENDING", "RETRY", "RUNNING")
        }
        if any(queue_counts.values()):
            raise RuntimeError(f"Staging runner probe requires an idle task queue: {queue_counts}")

        # This temporary approval exists only inside this workflow process.
        # The repository's production approval file remains unchanged.
        temp = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".json", delete=False
        )
        registration_file = Path(temp.name)
        with temp:
            json.dump({
                "approved_plugin_ids": [],
                "approved_worker_ids": ["github_issues_collector"],
            }, temp)

        registrar = AutomaticRegistrar(
            runtime,
            approval_file=str(registration_file),
        )
        registration = registrar.register_all(context={
            "storage": runtime.task_storage,
            "github_run_id": run_id,
            "github_run_attempt": attempt,
        })
        if "github_issues_collector" not in registration["workers"]:
            raise RuntimeError(
                f"Runner registrar did not load GitHub Issues worker: {registration}"
            )
        if registration["error_count"]:
            raise RuntimeError(f"Unexpected worker registration errors: {registration['errors']}")

        lease = runtime.runner_lease_manager
        fence_owner, fence_token = lease.fencing_context()
        scheduler = PublicSourceSchedulerState(
            runtime.task_storage,
            fencing_context=(fence_owner, fence_token),
        )
        source = {
            "id": probe_source_id,
            "name": "Staging GitHub Issues runner integration probe",
            "enabled": True,
            "worker_id": "github_issues_collector",
            "target_interval_seconds": 60,
            "max_items_per_poll": 5,
        }
        scheduler.register_sources([source])
        scheduled = _schedule_due_source_tasks(
            scheduler,
            runtime.task_manager,
            [source],
            set(registration["workers"]),
            now=datetime.now(timezone.utc),
        )
        if len(scheduled) != 1 or scheduled[0][0] != probe_source_id:
            raise RuntimeError(f"Runner scheduler did not queue exactly one probe task: {scheduled}")
        task_id = scheduled[0][1]
        task = runtime.task_manager.get_task(task_id)
        if not task or task.get("task_type") != "github_issues_collector":
            raise RuntimeError("Scheduled task is not routed to github_issues_collector")

        execution = runtime.execute_task(task_id)
        completed = runtime.task_manager.get_task(task_id)
        result = (completed or {}).get("result") or {}
        if execution.get("status") != "SUCCESS" or completed.get("status") != "SUCCESS":
            raise RuntimeError(
                f"Runner execution did not complete successfully: execution={execution}, task={completed}"
            )
        if result.get("request_count") != 1:
            raise RuntimeError("Runner-dispatched worker did not make exactly one API request")
        if int(result.get("saved") or 0) < 1 or not isinstance(result.get("sample_record"), dict):
            raise RuntimeError("Runner-dispatched worker did not persist a public issue record")
        if not result["sample_record"].get("url", "").startswith("https://github.com/"):
            raise RuntimeError("Runner-dispatched worker returned a non-public issue URL")

        scheduler.record_success(
            probe_source_id,
            cursor=result.get("max_updated_at_epoch"),
            etag=result.get("etag"),
            last_modified=result.get("last_modified"),
            status_code=result.get("status_code", 200),
            request_count=result.get("request_count", 1),
            task_id=task_id,
        )
        state = scheduler.get(probe_source_id)
        if (
            state.get("last_cursor") != result.get("max_updated_at_epoch")
            or state.get("last_request_count") != 1
            or state.get("active_task_id") is not None
        ):
            raise RuntimeError("Runner scheduler outcome did not persist correctly")

        lease.check()
        print("staging_github_issues_runner_e2e_status=PASS")
        print(f"staging_github_issues_runner_e2e_validation_id={validation_id}")
        print("staging_github_issues_runner_e2e_temporary_approval_only=true")
        print("staging_github_issues_runner_e2e_worker_registered=true")
        print("staging_github_issues_runner_e2e_source_task_scheduled=true")
        print("staging_github_issues_runner_e2e_execution_engine_dispatched=true")
        print("staging_github_issues_runner_e2e_task_status=SUCCESS")
        print(f"staging_github_issues_runner_e2e_request_count={result.get('request_count')}")
        print(f"staging_github_issues_runner_e2e_saved={result.get('saved')}")
        print("staging_github_issues_runner_e2e_scheduler_cursor_readback=true")
        print("staging_github_issues_runner_e2e_storage_target=STAGING")
    finally:
        if registrar is not None:
            registrar.shutdown()
        if scheduler is not None and fence_owner and fence_token:
            runtime.task_storage.fenced_atomic_update(
                scheduler.STORAGE_KEY,
                lambda current: {
                    key: value for key, value in (current or {}).items()
                    if key != probe_source_id
                },
                fence_owner,
                fence_token,
            )
        if task_id is not None and runtime.task_manager is not None:
            runtime.task_manager.delete_task(task_id)
        if registration_file is not None:
            registration_file.unlink(missing_ok=True)
        if runtime_started:
            runtime.shutdown()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"staging_github_issues_runner_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

"""Sequential live staging E2E for all seven public-source collectors."""
import json
import os
import re
import sys
import tempfile
from uuid import uuid4
from datetime import datetime, timezone
from pathlib import Path

from platform_core.monitoring.monitoring_repository import MonitoringRepository
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.runtime import ArchitectureRuntime
from platform_core.storage.apps_script_storage import AppsScriptStorage


EXPECTED = {
    "github_issues": "github_issues_collector",
    "stack_exchange": "stackexchange_collector",
    "hacker_news": "hackernews_collector",
    "discourse": "discourse_collector",
    "devto": "devto_collector",
    "lemmy": "lemmy_collector",
    "mastodon": "mastodon_collector",
}


def _payload(source):
    source_id = source["id"]
    data = {"limit": 5}
    if source_id == "stack_exchange":
        data.update({
            "site": source.get("site", "stackoverflow"),
            "query": source.get("query", "automation workflow manual process"),
            "tags": source.get("tags", ["automation", "workflow"]),
        })
    elif source_id == "hacker_news":
        # Match the independently passing staging HN E2E: broad story search.
        # A narrow "automation" query can return no persistable story hits.
        data["query"] = ""
    elif source_id == "mastodon":
        data["mode"] = "poll"
    return {"worker_id": source["worker_id"], "data": data}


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
    expected_ref = "refs/heads/work/all-public-sources-e2e"
    if os.environ.get("UWP_SOURCE_REF") != expected_ref:
        raise RuntimeError(f"This E2E must run from {expected_ref}")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    validation_id = f"{run_id}-{attempt}"
    with Path("config/public_sources.json").open("r", encoding="utf-8") as handle:
        config = json.load(handle)
    sources = [
        source for source in config.get("sources", [])
        if source.get("enabled") is True and source.get("id") in EXPECTED
    ]
    if {source["id"] for source in sources} != set(EXPECTED):
        raise RuntimeError("The public source config must contain all seven enabled collectors")
    if any(source.get("worker_id") != EXPECTED[source["id"]] for source in sources):
        raise RuntimeError("A public source worker ID does not match the expected collector")

    storage = AppsScriptStorage(url=url, token=token)
    health = storage.health_check()
    if health is not True:
        raise RuntimeError(f"Staging Apps Script health check did not confirm CONNECTED: {health!r}")
    # This probe executes registered workers directly in strict sequence; it
    # does not enqueue tasks, so avoid an unnecessary shared task_queue mutation.
    # Global runner lease, session state, monitoring, scheduler, and checkpoints
    # remain backed by fenced Apps Script storage.
    # The task queue itself is process-local because this probe never enqueues work.
    runtime = ArchitectureRuntime(
        task_storage=storage,
        lease_storage=storage,
        persistent_task_manager=False,
    )
    registrar = None
    temp_path = None
    runtime_started = False
    scheduler = None
    original_scheduler_state = None
    fence_owner = None
    fence_token = None
    task_ids = []
    try:
        runtime.initialize()
        runtime_started = True
        runtime._require_runner_lease()
        fence_owner, fence_token = runtime.runner_lease_manager.fencing_context()
        temp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".json", delete=False)
        temp_path = Path(temp.name)
        with temp:
            json.dump({
                "approved_plugin_ids": [],
                "approved_worker_ids": list(EXPECTED.values()),
            }, temp)

        registrar = AutomaticRegistrar(runtime, approval_file=str(temp_path))
        registration = registrar.register_all(context={
            "storage": runtime.task_storage,
            "github_run_id": run_id,
            "github_run_attempt": attempt,
        })
        missing = sorted(set(EXPECTED.values()) - set(registration.get("workers", {})))
        if missing or registration.get("error_count"):
            raise RuntimeError(
                f"All-seven worker registration failed: missing={missing}; "
                f"errors={registration.get('errors')}"
            )

        scheduler = PublicSourceSchedulerState(
            runtime.task_storage,
            fencing_context=(fence_owner, fence_token),
        )
        original_scheduler_state = runtime.task_storage.get(scheduler.STORAGE_KEY) or {}
        for source_id in EXPECTED:
            if (original_scheduler_state.get(source_id) or {}).get("active_task_id"):
                raise RuntimeError(
                    f"Refusing to overwrite existing active scheduler task for {source_id}"
                )
        scheduler.register_sources(sources)

        repository = MonitoringRepository(runtime.task_storage)
        results = []
        scheduled_task_ids = {}
        base_time = datetime.now(timezone.utc)

        # The Apps Script task_queue document can grow over time. This integration
        # exercises the registered runtime workers in strict sequence without
        # rewriting that shared queue for every source. The global runner lease
        # remains the cross-runner concurrency authority.
        for index, source in enumerate(sources):
            source_id = source["id"]
            worker_id = source["worker_id"]
            task_id = f"{validation_id}-{source_id}-{uuid4().hex[:8]}"
            task_ids.append(task_id)
            scheduled_task_ids[source_id] = task_id
            scheduler.record_task_scheduled(source_id, task_id)

            runtime._require_runner_lease()
            task_envelope = {
                "task_id": task_id,
                "task_type": worker_id,
                "status": "RUNNING",
                "payload": {"worker_id": worker_id, "data": _payload(source)["data"]},
            }
            result = runtime.worker_manager.execute(worker_id, task_envelope)
            if not isinstance(result, dict):
                raise RuntimeError(f"{source_id} returned a non-object worker result")

            request_count = int(result.get("request_count") or 0)
            max_requests = 2 if source_id == "mastodon" else 1
            if request_count < 1 or request_count > max_requests:
                raise RuntimeError(
                    f"{source_id} exceeded its bounded request budget: {request_count}"
                )

            if result.get("poll_status") == "RATE_LIMITED":
                scheduler.record_failure(
                    source_id,
                    f"{source_id} provider returned HTTP 429 during integrated E2E",
                    retry_after_seconds=int(result.get("backoff_seconds") or 0),
                    task_id=task_id,
                    now=base_time,
                )
                outcome = "RATE_LIMITED"
                duplicate_rejected = None
                saved = int(result.get("saved") or 0)
            else:
                saved = int(result.get("saved") or 0)
                if saved < 1 or not isinstance(result.get("sample_record"), dict):
                    diagnostics = {
                        key: result.get(key)
                        for key in (
                            "source", "mode", "query", "requested", "saved",
                            "inserted_count", "duplicate_count", "non_dict_hit_count",
                            "missing_object_id_count", "invalid_object_id_count",
                            "filtered_non_story_count", "filtered_hit_key_samples",
                            "http_status", "status_code", "poll_status",
                        )
                        if key in result
                    }
                    raise RuntimeError(
                        f"{source_id} returned no persistable public records; "
                        f"diagnostics={json.dumps(diagnostics, sort_keys=True)}"
                    )
                duplicate = repository.save_item(result["sample_record"])
                duplicate_rejected = duplicate.get("inserted") is not True
                if not duplicate_rejected:
                    raise RuntimeError(f"{source_id} duplicate sample was inserted twice")
                cursor = (
                    result.get("max_updated_at_epoch")
                    or result.get("max_creation_date")
                    or result.get("max_created_at_i")
                )
                status_code = int(result.get("http_status") or result.get("status_code") or 200)
                scheduler.record_success(
                    source_id,
                    cursor=cursor,
                    status_code=status_code,
                    request_count=request_count,
                    task_id=task_id,
                    now=base_time,
                )
                outcome = "SUCCESS"

            state = scheduler.get(source_id)
            if state.get("last_task_id") != task_id or state.get("active_task_id") is not None:
                raise RuntimeError(f"{source_id} scheduler task state did not persist")
            if outcome == "SUCCESS" and state.get("last_request_count") != request_count:
                raise RuntimeError(f"{source_id} scheduler request count did not persist")
            if outcome == "RATE_LIMITED" and state.get("consecutive_failures") != 1:
                raise RuntimeError(f"{source_id} rate-limit backoff state did not persist")

            runtime._require_runner_lease()
            results.append({
                "source": source_id,
                "worker": worker_id,
                "status": outcome,
                "requests": request_count,
                "saved": saved,
                "duplicate_rejected": duplicate_rejected,
            })
            print(
                f"all_sources_{source_id}_status={outcome} "
                f"requests={request_count} saved={saved} "
                f"duplicate_rejected={duplicate_rejected}"
            )

        if len(results) != 7:
            raise RuntimeError(f"Expected seven source results, got {len(results)}")
        state = runtime.task_storage.get(scheduler.STORAGE_KEY) or {}
        for item in results:
            source_state = state.get(item["source"]) or {}
            if source_state.get("last_task_id") != scheduled_task_ids[item["source"]]:
                raise RuntimeError(f"{item['source']} final Sheets scheduler readback mismatch")

        print("all_public_sources_e2e_status=PASS")
        print(f"all_public_sources_e2e_validation_id={validation_id}")
        print("all_public_sources_e2e_source_count=7")
        print("all_public_sources_e2e_max_concurrent_source_tasks=1")
        print("all_public_sources_e2e_duplicate_checks=PASS")
        print("all_public_sources_e2e_scheduler_sheets_readback=PASS")
        print("all_public_sources_e2e_storage_target=STAGING")
    finally:
        if scheduler is not None and original_scheduler_state is not None and fence_owner and fence_token:
            runtime.task_storage.fenced_atomic_update(
                scheduler.STORAGE_KEY,
                lambda _current: original_scheduler_state,
                fence_owner,
                fence_token,
            )
        if registrar is not None:
            registrar.shutdown()
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        lease_manager = getattr(runtime, "runner_lease_manager", None)
        lease_cleanup_pending = (
            lease_manager is not None
            and getattr(lease_manager, "fencing_token", None) is not None
        )
        if runtime_started or lease_cleanup_pending:
            # initialize() can fail after acquiring the global lease but before
            # setting runtime_started; always attempt confirmed lease cleanup.
            runtime.shutdown()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"all_public_sources_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

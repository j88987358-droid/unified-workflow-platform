"""Bounded live Stack Exchange -> Apps Script staging persistence E2E."""
import os
import re
import sys
import uuid
from datetime import datetime, timezone

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.apps_script_storage import AppsScriptStorage
from plugins.workers.stackexchange_collector.worker import StackExchangeCollectorWorker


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
    if os.environ.get("UWP_SOURCE_REF") != "refs/heads/work/stackexchange-worker-p1":
        raise RuntimeError("E2E must run from the isolated Stack Exchange feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    validation_id = f"{run_id}-{attempt}"
    owner = f"staging-stackexchange-e2e-{run_id}-{attempt}-{uuid.uuid4().hex[:8]}"
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")

    lease = RunnerLeaseManager(
        storage, lease_seconds=180, heartbeat_interval=45, owner=owner
    )
    worker = StackExchangeCollectorWorker()
    acquired = False
    scheduler = None
    scheduler_probe_id = f"stack_exchange_e2e_{validation_id}"
    fence_owner = None
    fence_token = None
    try:
        lease.acquire()
        acquired = True
        fence_owner, fence_token = lease.fencing_context()
        storage.set_monitoring_fencing_context(fence_owner, fence_token)
        worker.initialize({"storage": storage})

        now = datetime.now(timezone.utc)
        source = {
            "id": scheduler_probe_id,
            "enabled": True,
            "target_interval_seconds": 120,
        }
        scheduler = PublicSourceSchedulerState(
            storage, fencing_context=(fence_owner, fence_token)
        )
        scheduler.register_sources([source])

        # One bounded request against Stack Overflow's public API.
        result = worker.execute({"payload": {"data": {
            "site": "stackoverflow",
            "query": "python",
            "tags": ["python"],
            "limit": 10,
            "fromdate": max(0, int(now.timestamp()) - 180 * 86400),
        }}})
        if result.get("request_count") != 1:
            raise RuntimeError("Expected exactly one Stack Exchange API request")
        print(f"staging_stackexchange_e2e_poll_status={result.get('poll_status', 'SUCCESS')}")
        print(f"staging_stackexchange_e2e_http_status={result.get('http_status', 200)}")
        print(f"staging_stackexchange_e2e_requested={result.get('requested', 0)}")
        print(f"staging_stackexchange_e2e_saved={result.get('saved', 0)}")
        backoff = int(result.get("backoff_seconds") or 0)
        if result.get("poll_status") == "RATE_LIMITED":
            if result.get("http_status") != 429:
                raise RuntimeError("Rate-limited poll did not report HTTP 429")
            completed_at = datetime.now(timezone.utc)
            scheduler.record_failure(
                scheduler_probe_id,
                error="Stack Exchange HTTP 429 from live provider",
                retry_after_seconds=backoff,
                now=completed_at,
            )
            saved_state = scheduler.get(scheduler_probe_id)
            if saved_state.get("last_request_count") != 1:
                raise RuntimeError("Scheduler did not persist the single rate-limited request")
            if backoff > 0 and not saved_state.get("retry_after"):
                raise RuntimeError("Live provider 429 retry deadline was not persisted")
            if saved_state.get("consecutive_failures") != 1:
                raise RuntimeError("Live provider 429 was not persisted as a scheduler failure")
            if storage.get(scheduler.STORAGE_KEY).get(scheduler_probe_id) != saved_state:
                raise RuntimeError("Rate-limit scheduler read-back did not match persisted state")
            lease.check()
            print("staging_stackexchange_e2e_status=PASS_RATE_LIMITED")
            print(f"staging_stackexchange_e2e_validation_id={validation_id}")
            print("staging_stackexchange_e2e_worker_initialized=true")
            print("staging_stackexchange_e2e_api_request_count=1")
            print("staging_stackexchange_e2e_live_http_status=429")
            print(f"staging_stackexchange_e2e_selected_backoff_seconds={backoff}")
            print("staging_stackexchange_e2e_scheduler_failure_readback=true")
            print("staging_stackexchange_e2e_retry_deadline_readback=true")
            print("staging_stackexchange_e2e_storage_target=STAGING")
            return

        if int(result.get("saved") or 0) < 1:
            raise RuntimeError("No public Stack Overflow questions were saved")
        sample = result.get("sample_record")
        if not isinstance(sample, dict) or not sample.get("url", "").startswith(
            "https://stackoverflow.com/questions/"
        ):
            raise RuntimeError("Stack Exchange public question URL validation failed")

        duplicate = storage.monitor_upsert(sample)
        if duplicate.get("inserted") is not False:
            raise RuntimeError("Google Sheets duplicate rejection assertion failed")

        completed_at = datetime.now(timezone.utc)
        scheduler.record_success(
            scheduler_probe_id,
            cursor=result.get("max_creation_date"),
            request_count=result.get("request_count", 1),
            retry_after_seconds=backoff,
            now=completed_at,
        )
        saved_state = scheduler.get(scheduler_probe_id)
        if saved_state.get("last_cursor") != result.get("max_creation_date"):
            raise RuntimeError("Creation-date cursor did not persist to staging storage")
        if saved_state.get("last_request_count") != 1:
            raise RuntimeError("Scheduler did not persist exactly one API request")
        if backoff > 0 and not saved_state.get("retry_after"):
            raise RuntimeError("Stack Exchange provider backoff was not persisted")
        if storage.get(scheduler.STORAGE_KEY).get(scheduler_probe_id) != saved_state:
            raise RuntimeError("Scheduler state read-back did not match persisted state")

        lease.check()
        print("staging_stackexchange_e2e_status=PASS")
        print(f"staging_stackexchange_e2e_validation_id={validation_id}")
        print("staging_stackexchange_e2e_worker_initialized=true")
        print("staging_stackexchange_e2e_api_request_count=1")
        print(f"staging_stackexchange_e2e_requested={result.get('requested', 0)}")
        print(f"staging_stackexchange_e2e_saved={result.get('saved', 0)}")
        print(f"staging_stackexchange_e2e_inserted={result.get('inserted_count', 0)}")
        print("staging_stackexchange_e2e_duplicate_rejected=true")
        print("staging_stackexchange_e2e_creation_cursor_readback=true")
        print(f"staging_stackexchange_e2e_provider_backoff_seconds={backoff}")
        print("staging_stackexchange_e2e_scheduler_state_readback=true")
        print("staging_stackexchange_e2e_storage_target=STAGING")
    finally:
        try:
            worker.shutdown()
        finally:
            if acquired:
                try:
                    if scheduler is not None:
                        storage.fenced_atomic_update(
                            scheduler.STORAGE_KEY,
                            lambda current: {
                                key: value for key, value in (current or {}).items()
                                if key != scheduler_probe_id
                            },
                            fence_owner,
                            fence_token,
                        )
                finally:
                    lease.release()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"staging_stackexchange_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

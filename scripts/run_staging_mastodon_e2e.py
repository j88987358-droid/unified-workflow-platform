"""Bounded live Mastodon public timeline -> Apps Script staging E2E."""
import os
import re
import sys
import uuid
from datetime import datetime, timezone

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.apps_script_storage import AppsScriptStorage
from plugins.workers.mastodon_collector.worker import MastodonCollectorWorker


def main():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    if not re.match(r"^https://script\.google\.com/macros/(?:s/[^/]+|u/\d+/s/[^/]+)/exec$", url):
        raise RuntimeError("Refusing non-standard Apps Script deployment URL")
    if os.environ.get("UWP_SOURCE_REF") != "refs/heads/work/mastodon-worker-p1":
        raise RuntimeError("E2E must run from the isolated Mastodon feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    owner = f"staging-mastodon-e2e-{run_id}-{attempt}-{uuid.uuid4().hex[:8]}"
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")
    lease = RunnerLeaseManager(storage, lease_seconds=180, heartbeat_interval=45, owner=owner)
    worker = MastodonCollectorWorker()
    acquired = False
    scheduler = None
    probe_id = f"mastodon_e2e_{run_id}-{attempt}"
    fence_owner = fence_token = None
    try:
        lease.acquire()
        acquired = True
        fence_owner, fence_token = lease.fencing_context()
        storage.set_monitoring_fencing_context(fence_owner, fence_token)
        worker.initialize({"storage": storage})
        scheduler = PublicSourceSchedulerState(storage, fencing_context=(fence_owner, fence_token))
        scheduler.register_sources([{"id": probe_id, "enabled": True, "target_interval_seconds": 60}])
        result = worker.execute({"payload": {"data": {
            "base_url": "https://mastodon.social", "limit": 10, "mode": "poll",
        }}})
        print(f"staging_mastodon_e2e_poll_status={result.get('poll_status')}")
        print(f"staging_mastodon_e2e_http_status={result.get('http_status')}")
        print(f"staging_mastodon_e2e_requested={result.get('requested', 0)}")
        print(f"staging_mastodon_e2e_saved={result.get('saved', 0)}")
        request_count = int(result.get("request_count") or 0)
        if request_count < 1 or request_count > 2:
            raise RuntimeError("Expected one or two bounded Mastodon timeline API requests")
        if result.get("poll_status") == "RATE_LIMITED":
            scheduler.record_failure(probe_id, error="Mastodon HTTP 429 from live provider",
                retry_after_seconds=int(result.get("backoff_seconds") or 0),
                now=datetime.now(timezone.utc))
            state = scheduler.get(probe_id)
            if state.get("last_request_count") != request_count or state.get("consecutive_failures") != 1:
                raise RuntimeError("Mastodon rate-limit scheduler state did not persist")
            print("staging_mastodon_e2e_status=PASS_RATE_LIMITED")
            return
        if int(result.get("saved") or 0) < 1:
            raise RuntimeError("No public Mastodon statuses were saved")
        sample = result.get("sample_record")
        if not isinstance(sample, dict) or not sample.get("url", "").startswith("https://"):
            raise RuntimeError("Mastodon status URL validation failed")
        duplicate = storage.monitor_upsert(sample)
        if duplicate.get("inserted") is not False:
            raise RuntimeError("Google Sheets duplicate rejection assertion failed")
        now = datetime.now(timezone.utc)
        scheduler.record_success(probe_id, cursor=result.get("max_creation_date"),
            request_count=request_count, now=now)
        state = scheduler.get(probe_id)
        if state.get("last_cursor") != result.get("max_creation_date") or state.get("last_request_count") != request_count:
            raise RuntimeError("Mastodon cursor/request scheduler readback failed")
        if storage.get(scheduler.STORAGE_KEY).get(probe_id) != state:
            raise RuntimeError("Mastodon scheduler persistence readback mismatch")
        lease.check()
        print("staging_mastodon_e2e_status=PASS")
        print(f"staging_mastodon_e2e_api_request_count={request_count}")
        print(f"staging_mastodon_e2e_collection_source={result.get('collection_source')}")
        print(f"staging_mastodon_e2e_inserted={result.get('inserted_count', 0)}")
        print("staging_mastodon_e2e_duplicate_rejected=true")
        print("staging_mastodon_e2e_cursor_readback=true")
        print("staging_mastodon_e2e_scheduler_state_readback=true")
        print("staging_mastodon_e2e_storage_target=STAGING")
    finally:
        try:
            worker.shutdown()
        finally:
            if acquired:
                try:
                    if scheduler is not None:
                        storage.fenced_atomic_update(scheduler.STORAGE_KEY,
                            lambda current: {k: v for k, v in (current or {}).items() if k != probe_id},
                            fence_owner, fence_token)
                finally:
                    lease.release()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"staging_mastodon_e2e_status=FAIL error_type={type(exc).__name__}", file=sys.stderr)
        raise

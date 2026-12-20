"""Bounded staging-only GitHub Issues -> Apps Script persistence E2E."""
import os
import re
import sys
import uuid
from datetime import datetime, timezone

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.apps_script_storage import AppsScriptStorage
from plugins.workers.github_issues_collector.worker import GitHubIssuesCollectorWorker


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
    if os.environ.get("UWP_SOURCE_REF") not in {
        "refs/heads/work/github-issues-pagination-fix",
        "refs/heads/work/github-issues-worker-p1",
    }:
        raise RuntimeError("E2E must run from an isolated GitHub Issues worker branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    validation_id = f"{run_id}-{attempt}"
    owner = f"staging-gh-issues-e2e-{run_id}-{attempt}-{uuid.uuid4().hex[:8]}"
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")

    lease = RunnerLeaseManager(
        storage, lease_seconds=180, heartbeat_interval=45, owner=owner
    )
    worker = GitHubIssuesCollectorWorker()
    acquired = False
    cursor_key = f"staging_github_issues_e2e_cursor:{validation_id}"
    scheduler_probe_id = f"github_issues_e2e_{validation_id}"
    scheduler = None
    try:
        lease.acquire()
        acquired = True
        fence_owner, fence_token = lease.fencing_context()
        storage.set_monitoring_fencing_context(fence_owner, fence_token)
        worker.initialize({"storage": storage})

        # Use a fixed date qualifier for both bounded polls so the request
        # URI remains identical and the server can validate the saved ETag.
        since = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).isoformat().replace("+00:00", "Z")
        poll_data = {"query": "is:issue", "limit": 5, "page": 1, "since": since}
        result = worker.execute({"payload": {"data": poll_data}})
        if result.get("request_count") != 1:
            raise RuntimeError("Expected exactly one GitHub Search API request")
        if result.get("status_code") != 200:
            raise RuntimeError(f"Unexpected GitHub Search API status: {result.get('status_code')}")
        sample = result.get("sample_record")
        if not isinstance(sample, dict):
            raise RuntimeError(
                "No public issue was returned; refusing to claim persistence/dedupe pass"
            )
        if not sample.get("url", "").startswith("https://github.com/"):
            raise RuntimeError("Public GitHub issue URL validation failed")

        # The worker already inserted the record. Re-upsert must resolve to the
        # same source/source_id key and report inserted=false.
        duplicate = storage.monitor_upsert(sample)
        if duplicate.get("inserted") is not False:
            raise RuntimeError("Google Sheets duplicate rejection assertion failed")

        cursor_value = {
            "source": "github_issues",
            "cursor": result.get("max_updated_at_epoch"),
            "validation_id": validation_id,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if cursor_value["cursor"] is None:
            raise RuntimeError("Cannot persist a cursor without a valid updated_at value")
        storage.fenced_atomic_update(
            cursor_key,
            lambda _current: cursor_value,
            fence_owner,
            fence_token,
        )
        if storage.get(cursor_key) != cursor_value:
            raise RuntimeError("Staging cursor read-back assertion failed")

        # Exercise the same persisted scheduler state used by the runner.
        # A unique probe source ID prevents interference with live source state.
        scheduler = PublicSourceSchedulerState(
            storage, fencing_context=(fence_owner, fence_token)
        )
        scheduler.register_sources([{
            "id": scheduler_probe_id,
            "enabled": True,
            "target_interval_seconds": 60,
        }])
        scheduler.record_success(
            scheduler_probe_id,
            cursor=result.get("max_updated_at_epoch"),
            etag=result.get("etag"),
            last_modified=result.get("last_modified"),
            status_code=result.get("status_code", 200),
            request_count=1,
        )
        saved_headers = scheduler.request_headers(scheduler_probe_id)
        # GitHub Search may omit cache validators. Preserve real validators
        # when present; otherwise use a deliberately non-matching probe ETag
        # to verify that the worker sends conditional headers. A 200 is then
        # expected; only a real upstream validator can legitimately yield 304.
        validator_source = "github_api"
        if not saved_headers.get("If-None-Match") and not saved_headers.get("If-Modified-Since"):
            probe_etag = '"uwp-staging-conditional-probe-no-match"'
            scheduler.record_success(
                scheduler_probe_id,
                cursor=result.get("max_updated_at_epoch"),
                etag=probe_etag,
                last_modified=None,
                status_code=result.get("status_code", 200),
                request_count=1,
            )
            saved_headers = scheduler.request_headers(scheduler_probe_id)
            validator_source = "synthetic_probe"
        if not saved_headers:
            raise RuntimeError("Scheduler failed to produce conditional request headers")
        second_poll_data = {
            **poll_data,
            "request_headers": saved_headers,
        }
        second_result = worker.execute({"payload": {"data": second_poll_data}})
        if second_result.get("request_count") != 1:
            raise RuntimeError("Conditional poll must issue exactly one HTTP request")
        if second_result.get("conditional_headers_sent") != sorted(saved_headers.keys()):
            raise RuntimeError("Worker did not pass persisted conditional headers to HTTP client")
        if second_result.get("status_code") == 304:
            scheduler.record_not_modified(scheduler_probe_id)
            conditional_not_modified = True
        elif second_result.get("status_code") == 200:
            scheduler.record_success(
                scheduler_probe_id,
                cursor=second_result.get("max_updated_at_epoch"),
                etag=second_result.get("etag"),
                last_modified=second_result.get("last_modified"),
                status_code=200,
                request_count=1,
            )
            conditional_not_modified = False
        else:
            raise RuntimeError(
                f"Unexpected conditional poll status: {second_result.get('status_code')}"
            )
        scheduler_state = scheduler.get(scheduler_probe_id)
        if scheduler_state.get("last_request_count") != 1:
            raise RuntimeError("Scheduler did not persist one request per poll")
        if conditional_not_modified and scheduler_state.get("last_cursor") != result.get("max_updated_at_epoch"):
            raise RuntimeError("304 response incorrectly advanced the scheduler cursor")

        # Persist controlled pagination states to the real staging Apps Script
        # store. This does not issue additional GitHub API requests; it verifies
        # that page/window continuation survives a read-after-write round trip.
        scan_since = "2026-12-01T00:00:00Z"
        scan_until = "2026-12-20T00:00:00Z"
        current_window = {"since": scan_since, "until": scan_until}
        scheduler.record_pagination_progress(
            scheduler_probe_id,
            2,
            scan_since,
            scan_until,
            max_updated_at_epoch=result.get("max_updated_at_epoch"),
            pending_windows=[current_window],
        )
        page_two_state = scheduler.get(scheduler_probe_id)
        if (
            page_two_state.get("github_search_page") != 2
            or page_two_state.get("github_search_since") != scan_since
            or page_two_state.get("github_search_until") != scan_until
            or page_two_state.get("github_search_pending_windows") != [current_window]
            or page_two_state.get("last_cursor") != result.get("max_updated_at_epoch")
        ):
            raise RuntimeError("Staging page-2 continuation persistence assertion failed")

        # Match the runner's page-10 overflow strategy: split the saturated
        # interval at its midpoint and persist both inclusive windows in order.
        start = datetime.fromisoformat(scan_since.replace("Z", "+00:00"))
        end = datetime.fromisoformat(scan_until.replace("Z", "+00:00"))
        midpoint = start + (end - start) / 2
        left = {
            "since": start.isoformat().replace("+00:00", "Z"),
            "until": midpoint.isoformat().replace("+00:00", "Z"),
        }
        right = {
            "since": midpoint.isoformat().replace("+00:00", "Z"),
            "until": end.isoformat().replace("+00:00", "Z"),
        }
        scheduler.record_pagination_progress(
            scheduler_probe_id,
            1,
            left["since"],
            left["until"],
            max_updated_at_epoch=result.get("max_updated_at_epoch"),
            pending_windows=[left, right],
        )
        split_state = scheduler.get(scheduler_probe_id)
        if (
            split_state.get("github_search_page") != 1
            or split_state.get("github_search_since") != left["since"]
            or split_state.get("github_search_until") != left["until"]
            or split_state.get("github_search_pending_windows") != [left, right]
            or split_state.get("last_cursor") != result.get("max_updated_at_epoch")
        ):
            raise RuntimeError("Staging page-10 split-window persistence assertion failed")

        # Confirm the persisted queue is ordered and the successor window is
        # recoverable after re-reading from Apps Script storage.
        restored_windows = split_state.get("github_search_pending_windows") or []
        if len(restored_windows) != 2 or restored_windows[0] != left or restored_windows[1] != right:
            raise RuntimeError("Staging split-window read-back assertion failed")

        lease.check()
        print("staging_github_issues_e2e_status=PASS")
        print(f"staging_github_issues_e2e_validation_id={validation_id}")
        print(f"staging_github_issues_e2e_requested={result.get('requested', 0)}")
        print(f"staging_github_issues_e2e_saved={result.get('saved', 0)}")
        print(f"staging_github_issues_e2e_inserted={result.get('inserted_count', 0)}")
        print("staging_github_issues_e2e_duplicate_rejected=true")
        print("staging_github_issues_e2e_cursor_readback=true")
        print("staging_github_issues_e2e_github_api_request_calls=2")
        print("staging_github_issues_e2e_conditional_headers_persisted=true")
        print(f"staging_github_issues_e2e_validator_source={validator_source}")
        print(f"staging_github_issues_e2e_conditional_headers_sent={','.join(second_result.get('conditional_headers_sent', []))}")
        print(f"staging_github_issues_e2e_conditional_status={second_result.get('status_code')}")
        print(f"staging_github_issues_e2e_304_not_modified={str(conditional_not_modified).lower()}")
        print("staging_github_issues_e2e_scheduler_cursor_persisted=true")
        print("staging_github_issues_e2e_page2_continuation_persisted=true")
        print("staging_github_issues_e2e_page10_split_windows_persisted=true")
        print("staging_github_issues_e2e_pagination_state_readback=true")
        print("staging_github_issues_e2e_storage_target=STAGING")
    finally:
        try:
            worker.shutdown()
        finally:
            if acquired:
                try:
                    storage.delete(cursor_key)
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
            f"staging_github_issues_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

"""Bounded, staging-only Hacker News -> Google Sheets end-to-end check."""
import os
import re
import sys
import uuid
from datetime import datetime, timezone

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.apps_script_storage import AppsScriptStorage
from plugins.workers.hackernews_collector.worker import HackerNewsCollectorWorker


def main():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    if not re.match(r"^https://script\.google\.com/macros/(?:s/[^/]+|u/\d+/s/[^/]+)/exec$", url):
        raise RuntimeError("Refusing to use a non-standard Apps Script deployment URL")
    if os.environ.get("UWP_SOURCE_REF") != "refs/heads/work/p1-global-fencing-enforcement":
        raise RuntimeError("This staging check must run from the approved feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    owner = f"staging-hn-e2e-{run_id}-{attempt}-{uuid.uuid4().hex[:8]}"
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")

    lease = RunnerLeaseManager(storage, lease_seconds=180, heartbeat_interval=45, owner=owner)
    worker = HackerNewsCollectorWorker()
    acquired = False
    try:
        lease.acquire()
        acquired = True
        owner, fence = lease.fencing_context()
        storage.set_monitoring_fencing_context(owner, fence)
        worker.initialize({"storage": storage})

        # Exactly one bounded Algolia request; never run the production runner loop.
        result = worker.execute({
            "payload": {
                "data": {
                    "query": "",
                    "limit": 5,
                    "page": 0,
                }
            }
        })
        if result.get("request_count") != 1:
            raise RuntimeError("Expected exactly one Hacker News API request")
        sample = result.get("sample_record")
        if not isinstance(sample, dict):
            raise RuntimeError(
                "Hacker News returned no verifiable story; "
                f"requested={result.get('requested', 0)} "
                f"non_dict_hits={result.get('non_dict_hit_count', 0)} "
                f"missing_object_id={result.get('missing_object_id_count', 0)} "
                f"invalid_object_id={result.get('invalid_object_id_count', 0)}; "
                "cursor was not advanced"
            )

        # Re-submit the exact same collected item: the Sheets key source:source_id
        # must report an update (inserted=false), not create a second row.
        duplicate = storage.monitor_upsert(sample)
        if duplicate.get("inserted") is not False:
            raise RuntimeError("Duplicate prevention assertion failed")

        # Persist and read back a run-isolated cursor only after collection + dedupe pass.
        validation_id = f"{run_id}-{attempt}"
        cursor_key = f"staging_hn_e2e_cursor:{validation_id}"
        cursor_value = {
            "source": "hackernews",
            "cursor": int(result["max_created_at_i"]),
            "validation_id": validation_id,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        storage.fenced_atomic_update(
            cursor_key, lambda _current: cursor_value, owner, fence
        )
        persisted = storage.get(cursor_key)
        if persisted != cursor_value:
            raise RuntimeError("Staging cursor read-back assertion failed")

        lease.check()
        print("staging_hn_e2e_status=PASS")
        print(f"staging_hn_e2e_validation_id={validation_id}")
        print(f"staging_hn_e2e_requested={result.get('requested', 0)}")
        print(f"staging_hn_e2e_saved={result.get('saved', 0)}")
        print(f"staging_hn_e2e_inserted={result.get('inserted_count', 0)}")
        print("staging_hn_e2e_duplicate_rejected=true")
        print("staging_hn_e2e_cursor_readback=true")
        print("staging_hn_e2e_hn_api_request_calls=1")
        print("staging_hn_e2e_storage_target=STAGING")
    finally:
        try:
            worker.shutdown()
        finally:
            if acquired:
                lease.release()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"staging_hn_e2e_status=FAIL error_type={type(exc).__name__}", file=sys.stderr)
        raise

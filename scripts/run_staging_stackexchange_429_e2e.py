"""Isolated HTTP 429 -> Apps Script scheduler backoff staging probe."""
import os
import re
import sys
import uuid
from datetime import datetime, timedelta, timezone

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState
from platform_core.storage.apps_script_storage import AppsScriptStorage
from plugins.workers.stackexchange_collector.worker import StackExchangeCollectorWorker


class Simulated429Response:
    status_code = 429
    headers = {"Retry-After": "180"}

    def json(self):
        # Deliberately larger than Retry-After to verify max(header, API backoff).
        return {"backoff": 240, "quota_remaining": 0, "quota_max": 10000}


class Simulated429Session:
    def __init__(self):
        self.headers = {}
        self.calls = 0
        self.closed = False

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        if self.calls != 1:
            raise AssertionError("429 probe must make exactly one provider request")
        return Simulated429Response()

    def close(self):
        self.closed = True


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
    if os.environ.get("UWP_SOURCE_REF") != "refs/heads/work/stackexchange-worker-p1":
        raise RuntimeError("429 probe must run from the isolated Stack Exchange feature branch")

    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    probe_id = f"stack_exchange_429_probe_{run_id}_{attempt}"
    owner = f"stackexchange-429-probe-{run_id}-{attempt}-{uuid.uuid4().hex[:8]}"
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")

    lease = RunnerLeaseManager(storage, lease_seconds=180, heartbeat_interval=45, owner=owner)
    worker = StackExchangeCollectorWorker()
    fake_session = Simulated429Session()
    acquired = False
    scheduler = None
    fence_owner = None
    fence_token = None
    try:
        lease.acquire()
        acquired = True
        fence_owner, fence_token = lease.fencing_context()
        storage.set_monitoring_fencing_context(fence_owner, fence_token)
        worker.initialize({"storage": storage})
        worker.session.close()
        worker.session = fake_session

        scheduler = PublicSourceSchedulerState(
            storage, fencing_context=(fence_owner, fence_token)
        )
        scheduler.register_sources([{
            "id": probe_id,
            "enabled": True,
            "target_interval_seconds": 120,
        }])

        result = worker.execute({"payload": {"data": {
            "site": "stackoverflow",
            "query": "429 retry simulation",
            "limit": 1,
        }}})
        if result.get("http_status") != 429 or result.get("poll_status") != "RATE_LIMITED":
            raise RuntimeError("Worker did not classify the simulated response as HTTP 429")
        if result.get("request_count") != 1 or fake_session.calls != 1:
            raise RuntimeError("429 probe did not make exactly one provider request")
        if result.get("backoff_seconds") != 240:
            raise RuntimeError("Worker did not choose max(Retry-After=180, API backoff=240)")

        now = datetime.now(timezone.utc)
        saved = scheduler.record_failure(
            probe_id,
            error="Stack Exchange HTTP 429 (simulated staging probe)",
            retry_after_seconds=result["backoff_seconds"],
            now=now,
        )
        readback = scheduler.get(probe_id)
        if readback.get("retry_after") != saved.get("retry_after"):
            raise RuntimeError("Retry deadline did not persist to Apps Script storage")
        retry_at = datetime.fromisoformat(readback["retry_after"])
        if retry_at < now + timedelta(seconds=240):
            raise RuntimeError("Persisted retry deadline is shorter than provider backoff")
        if probe_id in scheduler.due_sources(now=now + timedelta(seconds=239)):
            raise RuntimeError("Scheduler marked the source due before the retry deadline")
        if probe_id not in scheduler.due_sources(now=retry_at + timedelta(seconds=1)):
            raise RuntimeError("Scheduler did not make the source due after the retry deadline")
        if readback.get("consecutive_failures") != 1:
            raise RuntimeError("429 was not persisted as a scheduler failure")

        lease.check()
        print("staging_stackexchange_429_e2e_status=PASS")
        print(f"staging_stackexchange_429_e2e_probe_id={probe_id}")
        print("staging_stackexchange_429_e2e_http_status=429")
        print("staging_stackexchange_429_e2e_request_count=1")
        print("staging_stackexchange_429_e2e_retry_after_header_seconds=180")
        print("staging_stackexchange_429_e2e_api_backoff_seconds=240")
        print(f"staging_stackexchange_429_e2e_selected_backoff_seconds={result['backoff_seconds']}")
        print("staging_stackexchange_429_e2e_sheets_retry_deadline_readback=true")
        print("staging_stackexchange_429_e2e_not_due_before_deadline=true")
        print("staging_stackexchange_429_e2e_due_after_deadline=true")
        print("staging_stackexchange_429_e2e_storage_target=STAGING")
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
                                if key != probe_id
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
            f"staging_stackexchange_429_e2e_status=FAIL error_type={type(exc).__name__}",
            file=sys.stderr,
        )
        raise

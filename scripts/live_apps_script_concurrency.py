"""Live Apps Script CAS concurrency check used only by the gated GitHub Actions workflow."""
import argparse
import os
import sys
import time
import uuid
from pathlib import Path

# Running this file directly puts scripts/ on sys.path, not the repository root.
# Add the root explicitly so platform_core imports work on clean hosted runners.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from platform_core.storage.apps_script_storage import AppsScriptStorage
from platform_core.execution.runner_lease_manager import RunnerLeaseManager

INCREMENTS_PER_RUNNER = 10


def storage():
    return AppsScriptStorage(
        url=os.environ["GOOGLE_APPS_SCRIPT_URL"],
        token=os.environ["GOOGLE_APPS_SCRIPT_TOKEN"],
        # Longer response window is scoped to this manual live integration test.
        # Production adapter defaults remain unchanged.
        timeout=(15, 120),
    )


def run_worker(adapter, key, owner):
    lease = RunnerLeaseManager(
        adapter,
        lease_seconds=180,
        heartbeat_interval=45,
        owner=owner,
    )
    lease.acquire()
    try:
        lease.check()
        for index in range(INCREMENTS_PER_RUNNER):
            started = time.monotonic()
            adapter.atomic_update(
                key,
                lambda current: {"count": int((current or {}).get("count", 0)) + 1},
                max_retries=100,
            )
            elapsed = time.monotonic() - started
            print(f"CAS update {index + 1}/{INCREMENTS_PER_RUNNER}: {elapsed:.2f}s")
        lease.check()
    finally:
        lease.release()


def cleanup_with_retry(adapter, key, attempts=5):
    last_error = None
    for attempt in range(attempts):
        try:
            adapter.delete(key)
            if adapter.get(key) is None:
                print("Verified isolated test key is absent.")
                return
        except Exception as exc:
            last_error = exc
            # DELETE is idempotent; verify state before retrying it.
            try:
                if adapter.get(key) is None:
                    print("Verified isolated test key is absent after uncertain DELETE response.")
                    return
            except Exception as verify_exc:
                last_error = verify_exc
        if attempt + 1 < attempts:
            delay = min(2 ** attempt, 8)
            print(f"Cleanup attempt {attempt + 1} incomplete; retrying in {delay}s.")
            time.sleep(delay)
    raise RuntimeError("Could not verify live-CAS test key cleanup") from last_error


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("init", "worker", "verify", "cleanup"))
    parser.add_argument("key")
    args = parser.parse_args()
    adapter = storage()

    if args.mode == "init":
        adapter.set(args.key, {"count": 0})
        print("Initialized isolated live-CAS test key.")
    elif args.mode == "worker":
        run_id = os.environ.get("GITHUB_RUN_ID", "local")
        run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
        job = os.environ.get("GITHUB_JOB", "worker")
        owner = f"live-cas-{run_id}-{run_attempt}-{job}-{uuid.uuid4().hex[:8]}"
        run_worker(adapter, args.key, owner)
        print(f"Runner completed {INCREMENTS_PER_RUNNER} increments and released its global lease.")
    elif args.mode == "verify":
        current = adapter.get(args.key)
        actual = int((current or {}).get("count", -1))
        expected = 2 * INCREMENTS_PER_RUNNER
        if actual != expected:
            raise SystemExit(
                f"CAS concurrency check failed: expected {expected}, got {actual}"
            )
        print(
            "PASS: two independent GitHub runners preserved "
            f"all {expected} increments."
        )
    elif args.mode == "cleanup":
        cleanup_with_retry(adapter, args.key)


if __name__ == "__main__":
    main()

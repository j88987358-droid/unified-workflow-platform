"""Staging E2E for the repository's ExecutionLeaseManager and Apps Script storage."""
import json
import os
import sys
import threading
import time
from uuid import uuid4

from platform_core.execution.lease_manager import ExecutionLeaseManager
from platform_core.storage.apps_script_storage import AppsScriptStorage

PREFIX = "uwp:staging:execution-lease-heartbeat-crash-recovery"


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True), flush=True)


def build_storage():
    url = os.environ.get("STAGING_APPS_SCRIPT_URL", "")
    token = os.environ.get("STAGING_APPS_SCRIPT_TOKEN", "")
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    storage = AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")
    return storage


def validate_heartbeat(storage, validation_id):
    task_id = f"heartbeat-{validation_id}"
    owner = f"heartbeat-runner-{validation_id}"
    manager = ExecutionLeaseManager(
        storage, lease_seconds=60, heartbeat_interval=5, owner=owner
    )
    heartbeat_count = 0
    count_lock = threading.Lock()
    original_heartbeat = storage.lease_heartbeat

    def counted_heartbeat(*args, **kwargs):
        nonlocal heartbeat_count
        result = original_heartbeat(*args, **kwargs)
        with count_lock:
            heartbeat_count += 1
        return result

    storage.lease_heartbeat = counted_heartbeat
    started = False
    try:
        start_result = manager.start(task_id)
        started = True
        if not isinstance(start_result, dict) or not start_result.get("success"):
            raise RuntimeError(f"Lease start did not succeed: {start_result!r}")

        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            with count_lock:
                observed = heartbeat_count
            if observed >= 2:
                break
            time.sleep(0.5)

        manager.check()
        with count_lock:
            observed = heartbeat_count
        if observed < 2:
            raise RuntimeError(
                "Heartbeat renewal timeout: expected at least two successful "
                f"renewals within 45 seconds; observed {observed}"
            )

        log(
            "execution_lease_heartbeat_passed",
            validation_id=validation_id,
            task_id=task_id,
            successful_heartbeats=observed,
            lease_seconds=60,
            heartbeat_interval_seconds=5,
            lease_check_valid=True,
        )
    finally:
        try:
            if started:
                manager.release()
        finally:
            storage.lease_heartbeat = original_heartbeat


def validate_crash_recovery(storage, validation_id):
    task_id = f"crash-recovery-{validation_id}"
    key = f"{PREFIX}:{validation_id}:checkpoint"
    crashed_owner = f"crashed-runner-{validation_id}"
    successor_owner = f"successor-runner-{validation_id}"
    lease_seconds = 30

    checkpoint = {
        "validation_id": validation_id,
        "cursor": 2,
        "completed_ids": ["item-001", "item-002"],
        "state": "RUNNING",
    }
    successor = None
    successor_started = False

    try:
        initial = storage.lease_start(
            task_id=task_id,
            owner=crashed_owner,
            lease_seconds=lease_seconds,
        )
        if not isinstance(initial, dict) or not initial.get("success"):
            raise RuntimeError(f"Initial lease acquisition failed: {initial!r}")

        storage.set(key, checkpoint)
        if storage.get(key) != checkpoint:
            raise RuntimeError("Initial crash checkpoint was not persisted")

        log(
            "simulated_runner_crash_checkpoint_persisted",
            validation_id=validation_id,
            task_id=task_id,
            cursor=checkpoint["cursor"],
            completed_count=len(checkpoint["completed_ids"]),
            lease_seconds=lease_seconds,
        )

        # Model process death: do not heartbeat or release the lease.
        time.sleep(lease_seconds + 5)

        successor = ExecutionLeaseManager(
            storage,
            lease_seconds=60,
            heartbeat_interval=10,
            owner=successor_owner,
        )
        successor_result = successor.start(task_id)
        successor_started = True
        if not isinstance(successor_result, dict) or not successor_result.get("success"):
            raise RuntimeError(
                f"Successor lease acquisition failed: {successor_result!r}"
            )

        restored = storage.get(key)
        if restored != checkpoint:
            raise RuntimeError("Successor did not restore the persisted checkpoint")

        # The old owner must no longer be able to renew the lease after takeover.
        stale_owner_rejected = False
        try:
            storage.lease_heartbeat(
                task_id=task_id,
                owner=crashed_owner,
                lease_seconds=lease_seconds,
            )
        except RuntimeError:
            stale_owner_rejected = True
        if not stale_owner_rejected:
            raise RuntimeError("Expired runner was still able to renew its lease")

        successor_checkpoint = {
            **restored,
            "cursor": 3,
            "completed_ids": ["item-001", "item-002", "item-003"],
            "state": "SUCCESS",
        }
        storage.set(key, successor_checkpoint)
        persisted = storage.get(key)
        if persisted != successor_checkpoint:
            raise RuntimeError("Successor checkpoint was not durably persisted")

        log(
            "execution_lease_crash_recovery_passed",
            validation_id=validation_id,
            task_id=task_id,
            restored_cursor=restored["cursor"],
            final_cursor=persisted["cursor"],
            final_state=persisted["state"],
            stale_owner_heartbeat_rejected=stale_owner_rejected,
            checkpoint_persisted=True,
        )
    finally:
        if successor_started and successor is not None:
            successor.release()
        storage.delete(key)
        if storage.get(key) is not None:
            raise RuntimeError("Staging test checkpoint cleanup failed")
        log("execution_lease_crash_recovery_cleanup_passed",
            validation_id=validation_id)


def main():
    validation_id = str(uuid4())
    storage = build_storage()
    validate_heartbeat(storage, validation_id)
    validate_crash_recovery(storage, validation_id)
    log(
        "execution_lease_heartbeat_crash_recovery_e2e_passed",
        validation_id=validation_id,
        storage_target="STAGING",
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log(
            "execution_lease_heartbeat_crash_recovery_e2e_failed",
            error_type=type(exc).__name__,
            error=str(exc),
        )
        sys.exit(1)

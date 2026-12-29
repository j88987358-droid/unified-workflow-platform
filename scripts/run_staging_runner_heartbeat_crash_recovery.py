"""Staging E2E for global runner heartbeat renewal and crashed-runner recovery."""
import json
import os
import sys
import threading
import time
from uuid import uuid4

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.storage.apps_script_storage import AppsScriptStorage

PREFIX = "uwp:staging:runner-heartbeat-crash-recovery"


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True))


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
    owner = f"heartbeat-check-{validation_id}"
    manager = RunnerLeaseManager(
        storage, lease_seconds=60, heartbeat_interval=5, owner=owner
    )
    heartbeat_count = 0
    count_lock = threading.Lock()
    original_heartbeat = storage.runner_lease_heartbeat

    def counted_heartbeat(*args, **kwargs):
        nonlocal heartbeat_count
        result = original_heartbeat(*args, **kwargs)
        with count_lock:
            heartbeat_count += 1
        return result

    storage.runner_lease_heartbeat = counted_heartbeat
    try:
        acquired = manager.acquire()
        token = acquired["fencing_token"]
        # Poll for heartbeat renewals instead of assuming thread scheduling
        # completes two renewals within a fixed 12-second sleep.
        deadline = time.monotonic() + 40
        observed = 0
        while time.monotonic() < deadline:
            with count_lock:
                observed = heartbeat_count
            if observed >= 2:
                break
            time.sleep(1)
        manager.check()
        with count_lock:
            observed = heartbeat_count
        if observed < 2:
            raise RuntimeError(
                "Heartbeat renewal timeout: expected at least two successful "
                f"renewals within 40 seconds; observed {observed}"
            )
        log(
            "runner_heartbeat_renewal_passed",
            validation_id=validation_id,
            fencing_token=token,
            successful_heartbeats=observed,
            lease_seconds=60,
            heartbeat_interval_seconds=5,
            lease_check_valid=True,
        )
    finally:
        try:
            manager.release()
        finally:
            storage.runner_lease_heartbeat = original_heartbeat


def validate_crash_recovery(storage, validation_id):
    key = f"{PREFIX}:{validation_id}:checkpoint"
    crashed_owner = f"simulated-crashed-runner-{validation_id}"
    acquired = storage.runner_lease_acquire(crashed_owner, 30)
    if acquired.get("acquired") is not True:
        raise RuntimeError("Could not acquire initial simulated runner lease")
    old_token = acquired.get("fencing_token")
    if type(old_token) is not int or old_token < 1:
        raise RuntimeError("Initial runner returned an invalid fencing token")

    initial_checkpoint = {
        "validation_id": validation_id,
        "cursor": 2,
        "completed_ids": ["item-001", "item-002"],
        "state": "RUNNING",
    }
    storage.fenced_atomic_update(
        key, lambda _current: initial_checkpoint, crashed_owner, old_token
    )
    log(
        "simulated_runner_crash_checkpoint_persisted",
        validation_id=validation_id,
        old_fencing_token=old_token,
        cursor=2,
        completed_count=2,
    )

    # Intentionally do not heartbeat or release this lease: this models a
    # runner process disappearing while its lease remains in shared storage.
    time.sleep(35)

    successor_owner = f"recovery-successor-{validation_id}"
    successor = RunnerLeaseManager(
        storage, lease_seconds=60, heartbeat_interval=10,
        owner=successor_owner,
    )
    try:
        successor_result = successor.acquire()
        new_token = successor_result["fencing_token"]
        if new_token <= old_token:
            raise RuntimeError("Successor fencing token did not advance")

        restored = storage.get(key)
        if restored != initial_checkpoint:
            raise RuntimeError("Successor did not restore the persisted checkpoint")

        stale_write_rejected = False
        try:
            storage.fenced_atomic_update(
                key,
                lambda current: {**current, "cursor": 99, "state": "STALE"},
                crashed_owner,
                old_token,
            )
        except RuntimeError:
            stale_write_rejected = True
        if not stale_write_rejected:
            raise RuntimeError("Stale crashed-runner write was not rejected")

        successor_checkpoint = {
            **restored,
            "cursor": 3,
            "completed_ids": ["item-001", "item-002", "item-003"],
            "state": "SUCCESS",
        }
        storage.fenced_atomic_update(
            key,
            lambda _current: successor_checkpoint,
            successor_owner,
            new_token,
        )
        persisted = storage.get(key)
        if persisted != successor_checkpoint:
            raise RuntimeError("Successor checkpoint was not durably persisted")

        log(
            "runner_crash_recovery_passed",
            validation_id=validation_id,
            old_fencing_token=old_token,
            successor_fencing_token=new_token,
            restored_cursor=restored["cursor"],
            final_cursor=persisted["cursor"],
            final_state=persisted["state"],
            stale_write_rejected=stale_write_rejected,
            checkpoint_persisted=True,
        )
    finally:
        successor.release()
        # This UUID-scoped test key contains no production data.
        storage.delete(key)
        if storage.get(key) is not None:
            raise RuntimeError("Staging test checkpoint cleanup failed")
        log("runner_heartbeat_crash_recovery_cleanup_passed",
            validation_id=validation_id)


def main():
    validation_id = str(uuid4())
    storage = build_storage()
    validate_heartbeat(storage, validation_id)
    validate_crash_recovery(storage, validation_id)
    log("runner_heartbeat_crash_recovery_e2e_passed",
         validation_id=validation_id, storage_target="STAGING")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log("runner_heartbeat_crash_recovery_e2e_failed",
             error_type=type(exc).__name__, error=str(exc))
        sys.exit(1)

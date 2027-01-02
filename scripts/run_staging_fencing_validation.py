import json
import os
import sys
import time
from uuid import uuid4

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.execution.runner_session_manager import RunnerSessionManager
from platform_core.storage.apps_script_storage import AppsScriptStorage
from platform_core.task_queue.persistent_task_manager import PersistentTaskManager
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from platform_core.task_queue.recovery_controller import RecoveryController


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True), flush=True)


def cleanup_step(action, operation):
    """Run one cleanup operation with an action-specific diagnostic."""
    log("staging_cleanup_started", action=action)
    try:
        result = operation()
    except Exception as exc:
        log(
            "staging_cleanup_failed",
            action=action,
            error_type=type(exc).__name__,
            error=str(exc),
        )
        raise
    log("staging_cleanup_succeeded", action=action)
    return result



def validate_runner_lease_expiry(storage, namespace):
    """Prove an abandoned runner lease expires and a successor gets a higher fence."""
    old_owner = f"staging-expired-owner-{uuid4().hex}"
    new_owner = f"staging-expiry-successor-{uuid4().hex}"
    probe_key = f"{namespace}:lease-expiry-probe"
    old_lease = storage.runner_lease_acquire(old_owner, lease_seconds=30)
    if old_lease.get("acquired") is not True or old_lease.get("owner") != old_owner:
        raise RuntimeError("Could not acquire isolated staging lease-expiry probe")
    old_token = old_lease.get("fencing_token")
    if type(old_token) is not int or old_token < 1:
        raise RuntimeError("Expired lease probe returned an invalid fencing token")

    # Deliberately do not start a heartbeat: model a runner process that has
    # disappeared. The Apps Script backend must reject it after expiry.
    time.sleep(31)
    old_check = storage.runner_lease_check(old_owner, old_token)
    if old_check.get("valid") is not False:
        raise RuntimeError("Abandoned runner lease remained valid after expiry")

    successor = storage.runner_lease_acquire(new_owner, lease_seconds=30)
    if successor.get("acquired") is not True or successor.get("owner") != new_owner:
        raise RuntimeError("Successor could not acquire the expired global runner lease")
    new_token = successor.get("fencing_token")
    if type(new_token) is not int or new_token <= old_token:
        raise RuntimeError("Successor fencing token did not advance after lease expiry")

    try:
        stale_write_rejected = False
        try:
            storage.fenced_atomic_update(
                probe_key, lambda current: {"owner": old_owner},
                old_owner, old_token,
            )
        except RuntimeError:
            stale_write_rejected = True
        if not stale_write_rejected:
            raise RuntimeError("Expired runner was able to write with its stale fencing token")

        storage.fenced_atomic_update(
            probe_key, lambda current: {"owner": new_owner},
            new_owner, new_token,
        )
        saved = storage.get(probe_key)
        if saved != {"owner": new_owner}:
            raise RuntimeError("Successor fenced write did not persist")
        log(
            "staging_runner_lease_expiry_recovery_passed",
            old_lease_expired=True,
            successor_acquired=True,
            old_fencing_token=old_token,
            new_fencing_token=new_token,
            stale_write_rejected=stale_write_rejected,
            successor_write_persisted=True,
        )
    finally:
        cleanup_errors = []
        try:
            cleanup_step("delete_lease_expiry_probe", lambda: storage.delete(probe_key))
        except Exception as exc:
            cleanup_errors.append(("delete_lease_expiry_probe", type(exc).__name__))
        try:
            release = cleanup_step(
                "release_lease_expiry_successor",
                lambda: storage.runner_lease_release(new_owner, new_token),
            )
            if release.get("released") is not True:
                raise RuntimeError("Could not release staging lease-expiry successor lease")
        except Exception as exc:
            cleanup_errors.append(("release_lease_expiry_successor", type(exc).__name__))
        if cleanup_errors:
            log("staging_cleanup_incomplete", failures=cleanup_errors)
            raise RuntimeError("Staging lease-expiry probe cleanup was incomplete")


def main():
    # Enable safe response metadata diagnostics for this isolated staging run.
    os.environ.setdefault("UWP_STORAGE_DIAGNOSTICS", "true")
    storage = AppsScriptStorage(
        url=os.environ["STAGING_APPS_SCRIPT_URL"],
        token=os.environ["STAGING_APPS_SCRIPT_TOKEN"],
    )
    if not storage.health_check():
        raise RuntimeError("Staging Apps Script health check failed")

    validate_runner_lease_expiry(storage, f"uwp:staging:expiry:{uuid4().hex}")

    validation_id = uuid4().hex
    owner_a = f"staging-fence-a-{validation_id}"
    owner_b = f"staging-fence-b-{validation_id}"
    namespace = f"uwp:staging:fencing:{validation_id}"
    task_id = None
    recovery_task_id = None
    # RunnerSessionManager persists to f"{namespace}:state". Keep cleanup
    # pointed at the exact key used by the manager.
    session_key = f"{namespace}:state"

    lease_a = RunnerLeaseManager(
        storage, lease_seconds=30, heartbeat_interval=10, owner=owner_a
    )
    lease_b = RunnerLeaseManager(
        storage, lease_seconds=30, heartbeat_interval=10, owner=owner_b
    )
    manager_a = None
    manager_b = None
    session_a = None

    try:
        # Real backend contention check: Runner B must not acquire while A
        # owns the global lease.
        lease_a.acquire()
        contention_rejected = False
        try:
            lease_b.acquire()
        except RuntimeError as exc:
            if "Another runner currently holds the global runner lease" not in str(exc):
                raise
            contention_rejected = True
        if not contention_rejected or lease_b._started:
            raise RuntimeError("Global single-runner contention was not enforced")

        context_a = lease_a.fencing_context()
        manager_a = PersistentTaskManager(storage, fencing_context=context_a)
        task = manager_a.create_task(
            task_type="staging.fencing_validation",
            payload={"marker": "UWP_STAGING_FENCING_VALIDATION", "validation_id": validation_id},
            priority=1,
            idempotency_key=f"{namespace}:task",
        )
        task_id = task["task_id"]

        lifecycle_a = TaskLifecycleManager(manager_a)
        lifecycle_a.mark_running(task_id)
        lifecycle_a.mark_failed(task_id, details={"reason": "staging fencing validation"})

        session_a = RunnerSessionManager(
            storage=storage,
            namespace=namespace,
            fencing_context=context_a,
        )
        session_a.start(run_id=validation_id, owner=owner_a)
        session_a.checkpoint(owner_a, {"marker": "A_CHECKPOINT"})

        old_token = context_a[1]
        lease_a.release()

        lease_b.acquire()
        context_b = lease_b.fencing_context()

        # A successor session must restore the previous durable checkpoint
        # only after it has acquired the new global lease/fencing token.
        # Initialize the successor's task manager immediately after acquiring
        # its lease. If session restoration fails, finally can still use the
        # current owner's fence to remove the isolated staging task records.
        manager_b = PersistentTaskManager(storage, fencing_context=context_b)
        session_b = RunnerSessionManager(
            storage=storage,
            namespace=namespace,
            fencing_context=context_b,
        )
        restored_state = session_b.start(
            run_id=f"{validation_id}-successor",
            owner=owner_b,
            allow_takeover=True,
        )
        if restored_state.get("checkpoint") != {"marker": "A_CHECKPOINT"}:
            raise RuntimeError("Successor did not restore Runner A checkpoint")
        if restored_state.get("generation") != 2:
            raise RuntimeError("Successor session generation did not advance")
        if context_b[1] <= old_token:
            raise RuntimeError("New runner did not receive a higher fencing token")

        # Exercise real stale-task recovery against the staging backend while
        # Runner B owns the global lease. The task-level lease is claimed by
        # RecoveryController, and all task/recovery-event writes are fenced.
        recovery_task = manager_b.create_task(
            task_type="staging.fencing_recovery_validation",
            payload={"marker": "UWP_STAGING_RECOVERY_VALIDATION", "validation_id": validation_id},
            priority=1,
            idempotency_key=f"{namespace}:recovery-task",
        )
        recovery_task_id = recovery_task["task_id"]
        lifecycle_b = TaskLifecycleManager(manager_b)
        lifecycle_b.mark_running(recovery_task_id)

        def age_recovery_task(data):
            target = data.get("tasks", {}).get(recovery_task_id)
            if target is None or target.get("status") != "RUNNING":
                raise RuntimeError("Staging recovery task was not RUNNING")
            target["started_at"] = "2000-01-01T00:00:00+00:00"
            target["updated_at"] = "2000-01-01T00:00:00+00:00"
            return target

        manager_b.mutate_tasks(age_recovery_task)
        recovery = RecoveryController(
            task_manager=manager_b,
            lifecycle_manager=lifecycle_b,
            retry_controller=RetryController(
                manager_b, base_delay_seconds=1, max_delay_seconds=2
            ),
            stale_after_seconds=60,
            lease_storage=storage,
        )
        recovered = recovery.recover_task(recovery_task_id)
        saved_recovery_task = manager_b.get_task(recovery_task_id)
        if not isinstance(recovered, dict) or recovered.get("status") != "RETRY":
            raise RuntimeError("Staging watchdog recovery did not schedule RETRY")
        if saved_recovery_task is None or saved_recovery_task.get("status") != "RETRY":
            raise RuntimeError("Staging recovery task status was not persisted")
        recovery_events = recovery.get_recovery_history(recovery_task_id)
        event_types = {event.get("event_type") for event in recovery_events}
        if not {"RECOVERY_STARTED", "RECOVERY_COMPLETED"}.issubset(event_types):
            raise RuntimeError("Staging recovery lifecycle events were not persisted")
        if not manager_b.delete_task(recovery_task_id):
            raise RuntimeError("Could not delete the marked staging recovery task")

        # A stale runner must not create or mutate task state after B takes over.
        stale_task_rejected = False
        try:
            manager_a.create_task(
                task_type="staging.stale_write_must_fail",
                payload={"validation_id": validation_id},
                idempotency_key=f"{namespace}:stale-task",
            )
        except RuntimeError:
            stale_task_rejected = True
        if not stale_task_rejected:
            raise RuntimeError("Stale runner task creation was not rejected")

        stale_retry_rejected = False
        try:
            RetryController(manager_a, base_delay_seconds=1, max_delay_seconds=2).handle_failure(
                task_id, error="stale runner retry must be rejected"
            )
        except RuntimeError:
            stale_retry_rejected = True
        if not stale_retry_rejected:
            raise RuntimeError("Stale runner retry mutation was not rejected")

        stale_checkpoint_rejected = False
        try:
            session_a.checkpoint(owner_a, {"marker": "STALE_CHECKPOINT"})
        except RuntimeError:
            stale_checkpoint_rejected = True
        if not stale_checkpoint_rejected:
            raise RuntimeError("Stale runner checkpoint was not rejected")

        # Read-only checks confirm rejected attempts did not change persisted state.
        saved_task = manager_b.get_task(task_id)
        if saved_task is None or saved_task.get("status") != "FAILED":
            raise RuntimeError("Stale retry changed task state unexpectedly")

        # The current owner can still write, proving the backend did not fail closed globally.
        manager_b.update_status(task_id, "SUCCESS")
        if manager_b.get_task(task_id).get("status") != "SUCCESS":
            raise RuntimeError("Current runner could not mutate task state")

        if not manager_b.delete_task(task_id):
            raise RuntimeError("Could not delete the marked staging task")
        storage.delete(session_key)
        if storage.get(session_key) is not None:
            raise RuntimeError("Staging runner session cleanup verification failed")

        log(
            "staging_fencing_validation_passed",
            validation_id=validation_id,
            old_fencing_token=old_token,
            new_fencing_token=context_b[1],
            stale_task_create_rejected=stale_task_rejected,
            stale_retry_rejected=stale_retry_rejected,
            stale_checkpoint_rejected=stale_checkpoint_rejected,
            single_runner_contention_rejected=contention_rejected,
            successor_checkpoint_restored=True,
            successor_session_generation=restored_state["generation"],
            stale_task_recovery_completed=True,
            recovery_retry_persisted=True,
            recovery_events_persisted=True,
            current_owner_write_accepted=True,
            cleanup_completed=True,
        )
    finally:
        # Cleanup only through a manager bound to the lease that is still held.
        # Never fall back to Runner A after its lease has been released.
        active_lease = (
            lease_b if lease_b._started
            else lease_a if lease_a._started
            else None
        )
        active_manager = (
            manager_b if lease_b._started
            else manager_a if lease_a._started
            else None
        )
        if active_lease is not None and active_manager is None:
            try:
                active_manager = PersistentTaskManager(
                    storage, fencing_context=active_lease.fencing_context()
                )
            except Exception as cleanup_exc:
                log(
                    "staging_cleanup_task_manager_unavailable",
                    error_type=type(cleanup_exc).__name__,
                )

        if active_manager is not None:
            for cleanup_task_id in (recovery_task_id, task_id):
                if cleanup_task_id is not None:
                    try:
                        cleanup_step(
                            f"delete_task_{cleanup_task_id}",
                            lambda task_id=cleanup_task_id: active_manager.delete_task(task_id),
                        )
                    except Exception as cleanup_exc:
                        log(
                            "staging_cleanup_task_failed",
                            error_type=type(cleanup_exc).__name__,
                        )
        elif recovery_task_id is not None or task_id is not None:
            log(
                "staging_cleanup_task_deferred",
                reason="no_active_fenced_manager",
            )

        # The session key is unique to this validation run. Attempt its cleanup
        # whenever one of the validation runners still owns the global lease.
        if active_lease is not None:
            try:
                cleanup_step("delete_runner_session_state", lambda: storage.delete(session_key))
            except Exception as cleanup_exc:
                log(
                    "staging_cleanup_session_failed",
                    error_type=type(cleanup_exc).__name__,
                )
        else:
            log(
                "staging_cleanup_session_deferred",
                reason="no_active_runner_lease",
            )

        for lease_name, lease in (("b", lease_b), ("a", lease_a)):
            if lease._started:
                try:
                    cleanup_step(
                        f"release_runner_lease_{lease_name}",
                        lease.release,
                    )
                except Exception as cleanup_exc:
                    log(
                        "staging_cleanup_lease_release_failed",
                        lease=lease_name,
                        error_type=type(cleanup_exc).__name__,
                    )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        cause = exc.__cause__
        error_text = str(exc)
        cause_text = str(cause) if cause is not None else None
        # Redact deployment credentials/URL if a lower-level request error
        # happens to include them in its message.
        for secret in (
            os.environ.get("STAGING_APPS_SCRIPT_TOKEN", ""),
            os.environ.get("STAGING_APPS_SCRIPT_URL", ""),
        ):
            if secret:
                error_text = error_text.replace(secret, "<redacted>")
                if cause_text is not None:
                    cause_text = cause_text.replace(secret, "<redacted>")
        log(
            "staging_fencing_validation_failed",
            error_type=type(exc).__name__,
            error=error_text,
            cause_type=type(cause).__name__ if cause is not None else None,
            cause=cause_text,
        )
        sys.exit(1)

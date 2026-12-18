"""Verify a two-run staging runner handoff against the real Apps Script backend."""
import os
import re
import sys
from uuid import uuid4

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.execution.runner_session_manager import RunnerSessionManager
from platform_core.storage.apps_script_storage import AppsScriptStorage


def emit(event, **fields):
    import json
    print(json.dumps({"event": event, **fields}, sort_keys=True))


def main():
    phase = os.environ.get("UWP_HANDOFF_PHASE", "").strip()
    probe_id = os.environ.get("UWP_HANDOFF_PROBE_ID", "").strip()
    parent_run_id = os.environ.get("UWP_HANDOFF_PARENT_RUN_ID", "").strip()
    run_id = os.environ.get("GITHUB_RUN_ID", "").strip()
    if phase not in {"start", "successor"}:
        raise RuntimeError("UWP_HANDOFF_PHASE must be start or successor")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", probe_id):
        raise RuntimeError("Invalid or missing staging handoff probe ID")
    if not run_id:
        raise RuntimeError("GITHUB_RUN_ID is required")
    if phase == "successor" and not parent_run_id:
        raise RuntimeError("Successor phase requires the parent run ID")

    storage = AppsScriptStorage(
        url=os.environ["STAGING_APPS_SCRIPT_URL"],
        token=os.environ["STAGING_APPS_SCRIPT_TOKEN"],
    )
    if storage.health_check() is not True:
        raise RuntimeError("Staging Apps Script health check failed")

    namespace = f"uwp:staging:runner-handoff:{probe_id}"
    session_key = f"{namespace}:state"
    owner = f"staging-handoff-{probe_id}-{phase}-{run_id}"
    lease = RunnerLeaseManager(
        storage, lease_seconds=180, heartbeat_interval=60, owner=owner
    )
    acquired = False
    try:
        lease.acquire()
        acquired = True
        context = lease.fencing_context()
        manager = RunnerSessionManager(
            storage, namespace=namespace, fencing_context=context
        )

        if phase == "start":
            state = manager.start(run_id=run_id, owner=owner)
            checkpoint = {
                "probe_id": probe_id,
                "checkpoint_marker": "persisted-by-parent-run",
                "parent_run_id": run_id,
            }
            manager.checkpoint(owner, checkpoint)
            finished = manager.finish(owner, queue_pending=True)
            if finished.get("status") != "HANDOFF_PENDING":
                raise RuntimeError("Parent session did not enter HANDOFF_PENDING")
            old_token = context[1]
            lease.release()
            acquired = False
            lease_check = storage.runner_lease_check(owner, old_token)
            if lease_check.get("valid") is not False:
                raise RuntimeError("Parent runner lease was not released before dispatch")
            saved = storage.get(session_key)
            if not isinstance(saved, dict) or saved.get("checkpoint") != checkpoint:
                raise RuntimeError("Parent checkpoint was not durably persisted")
            emit(
                "staging_runner_handoff_parent_ready",
                probe_id=probe_id,
                parent_run_id=run_id,
                generation=state.get("generation"),
                checkpoint_persisted=True,
                session_status=saved.get("status"),
                parent_lease_released=True,
                fencing_token=old_token,
            )
            return

        restored = manager.start(
            run_id=run_id, owner=owner, allow_takeover=True
        )
        expected_checkpoint = {
            "probe_id": probe_id,
            "checkpoint_marker": "persisted-by-parent-run",
            "parent_run_id": parent_run_id,
        }
        if restored.get("generation") != 2:
            raise RuntimeError("Successor session generation was not 2")
        if restored.get("checkpoint") != expected_checkpoint:
            raise RuntimeError("Successor did not restore the parent's exact checkpoint")
        new_token = context[1]
        if type(new_token) is not int or new_token < 1:
            raise RuntimeError("Successor received an invalid fencing token")
        finished = manager.finish(owner, queue_pending=False)
        if finished.get("status") != "COMPLETED":
            raise RuntimeError("Successor session did not complete cleanly")
        storage.delete(session_key)
        lease.release()
        acquired = False
        emit(
            "staging_runner_handoff_successor_passed",
            probe_id=probe_id,
            parent_run_id=parent_run_id,
            successor_run_id=run_id,
            generation=restored.get("generation"),
            checkpoint_restored=True,
            successor_fencing_token=new_token,
            session_completed=True,
            cleanup_completed=True,
        )
    finally:
        if acquired:
            lease.release()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        emit(
            "staging_runner_handoff_failed",
            error_type=type(exc).__name__,
            error=str(exc)[:500],
        )
        sys.exit(1)

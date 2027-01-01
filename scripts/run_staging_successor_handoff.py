"""Two-workflow-run successor handoff validation against staging storage only."""
import json
import os
import subprocess
import sys
from uuid import uuid4

from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.execution.runner_session_manager import RunnerSessionManager
from platform_core.storage.apps_script_storage import AppsScriptStorage

PREFIX = "uwp:staging:successor-handoff"


def log(event, **fields):
    print(json.dumps({"event": event, **fields}, sort_keys=True))


def build_storage():
    url = os.environ.get("STAGING_APPS_SCRIPT_URL", "")
    token = os.environ.get("STAGING_APPS_SCRIPT_TOKEN", "")
    if not url or not token:
        raise RuntimeError("Staging Apps Script secrets are required")
    storage = AppsScriptStorage(url=url, token=token)
    if not storage.health_check():
        raise RuntimeError("Staging Apps Script health check failed")
    return storage


def dispatch_successor(validation_id):
    ref = os.environ.get("UWP_RUNNER_REF", "work/phase1-seven-source-integration")
    command = [
        "gh", "workflow", "run", "staging-successor-handoff-e2e.yml",
        "--ref", ref, "-f", "stage=successor",
        "-f", f"validation_id={validation_id}",
    ]
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    if result.returncode:
        detail = (result.stderr or result.stdout or "unknown dispatch error").strip()
        raise RuntimeError(f"Staging successor dispatch failed: {detail[:400]}")
    log("staging_successor_dispatched", validation_id=validation_id,
        dispatch_output=(result.stdout or "").strip())


def first_stage(storage):
    validation_id = str(uuid4())
    owner = f"staging-handoff-first-{validation_id}"
    namespace = f"{PREFIX}:{validation_id}"
    manifest_key = f"{namespace}:manifest"
    session = RunnerSessionManager(storage, namespace=namespace)
    lease = RunnerLeaseManager(storage, lease_seconds=90, heartbeat_interval=20, owner=owner)
    try:
        lease.acquire()
        context = lease.fencing_context()
        session = RunnerSessionManager(storage, namespace=namespace, fencing_context=context)
        state = session.start(run_id=os.environ.get("GITHUB_RUN_ID", "first"), owner=owner)
        checkpoint = {
            "marker": "UWP_STAGING_SUCCESSOR_CHECKPOINT",
            "validation_id": validation_id,
            "source_run_id": os.environ.get("GITHUB_RUN_ID", ""),
            "cursor": "after-record-001",
        }
        session.checkpoint(owner, checkpoint)
        session.finish(owner, queue_pending=True)
        storage.set(manifest_key, {
            "marker": "UWP_STAGING_SUCCESSOR_HANDOFF",
            "validation_id": validation_id,
            "namespace": namespace,
            "checkpoint": checkpoint,
            "first_generation": state["generation"],
            "first_fencing_token": context[1],
        })
        lease.release()
        log("staging_first_stage_persisted", validation_id=validation_id,
            generation=state["generation"], lease_released=True)
    except Exception:
        if lease._started:
            lease.release()
        raise
    dispatch_successor(validation_id)


def successor_stage(storage, validation_id):
    if not validation_id:
        raise RuntimeError("Successor stage requires validation_id")
    namespace = f"{PREFIX}:{validation_id}"
    manifest_key = f"{namespace}:manifest"
    manifest = storage.get(manifest_key)
    if not isinstance(manifest, dict) or manifest.get("marker") != "UWP_STAGING_SUCCESSOR_HANDOFF":
        raise RuntimeError("Staging handoff manifest missing or invalid")
    if manifest.get("validation_id") != validation_id or manifest.get("namespace") != namespace:
        raise RuntimeError("Staging handoff manifest identity mismatch")

    owner = f"staging-handoff-successor-{validation_id}"
    lease = RunnerLeaseManager(storage, lease_seconds=90, heartbeat_interval=20, owner=owner)
    try:
        lease.acquire()
        context = lease.fencing_context()
        session = RunnerSessionManager(storage, namespace=namespace, fencing_context=context)
        state = session.start(
            run_id=os.environ.get("GITHUB_RUN_ID", "successor"),
            owner=owner,
            allow_takeover=True,
        )
        expected = manifest.get("checkpoint")
        if state.get("checkpoint") != expected:
            raise RuntimeError("Successor did not restore the first run checkpoint")
        if state.get("generation") != int(manifest.get("first_generation", 0)) + 1:
            raise RuntimeError("Successor session generation did not increment")
        if context[1] <= int(manifest.get("first_fencing_token", 0)):
            raise RuntimeError("Successor fencing token did not advance")

        session.finish(owner, queue_pending=False)
        # Remove only this uniquely marked staging test record.
        storage.delete(f"{namespace}:state")
        storage.delete(manifest_key)
        if storage.get(f"{namespace}:state") is not None or storage.get(manifest_key) is not None:
            raise RuntimeError("Staging handoff cleanup verification failed")
        log("staging_successor_handoff_e2e_passed", validation_id=validation_id,
            first_generation=manifest["first_generation"],
            successor_generation=state["generation"],
            first_fencing_token=manifest["first_fencing_token"],
            successor_fencing_token=context[1],
            checkpoint_restored=True, cleanup_completed=True)
    finally:
        if lease._started:
            lease.release()


def main():
    stage = os.environ.get("UWP_STAGING_HANDOFF_STAGE", "").strip().lower()
    validation_id = os.environ.get("UWP_STAGING_HANDOFF_ID", "").strip()
    storage = build_storage()
    if stage == "first":
        if validation_id:
            raise RuntimeError("First stage must not receive a validation_id")
        first_stage(storage)
    elif stage == "successor":
        successor_stage(storage, validation_id)
    else:
        raise RuntimeError("UWP_STAGING_HANDOFF_STAGE must be first or successor")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log("staging_successor_handoff_failed", error_type=type(exc).__name__, error=str(exc))
        sys.exit(1)

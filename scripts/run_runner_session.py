"""Run one bounded platform session and request a successor when work remains."""
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from platform_core.runtime import ArchitectureRuntime
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.monitoring.public_source_scheduler_state import PublicSourceSchedulerState


def _pending_work(task_manager, lease_storage=None):
    """Return whether another session can safely make progress.

    PENDING/RETRY tasks are immediately resumable. RUNNING tasks are only
    considered resumable when the distributed task lease can be inspected
    successfully and is confirmed inactive. Active or unverifiable leases
    must not create an endless chain of successor runners.
    """
    if (
        task_manager.list_tasks(status="PENDING")
        or task_manager.list_tasks(status="RETRY")
    ):
        return True

    running_tasks = task_manager.list_tasks(status="RUNNING")
    if not running_tasks:
        return False

    # Preserve compatibility for local/test callers without a lease adapter.
    if lease_storage is None:
        return True

    inspect = getattr(lease_storage, "lease_inspect", None)
    if not callable(inspect):
        return False

    for task in running_tasks:
        try:
            result = inspect(task.get("task_id"))
        except Exception:
            continue
        if (
            isinstance(result, dict)
            and result.get("success") is True
            and result.get("active") is False
        ):
            return True
    return False


def _dispatch_successor(run=subprocess.run, sleep=time.sleep, max_attempts=3):
    """Dispatch a successor, retrying transient GitHub CLI/API failures."""
    workflow = os.environ.get("UWP_RUNNER_WORKFLOW", "phase-a-runner-session.yml")
    ref = os.environ.get("UWP_RUNNER_REF", "work/phase1-seven-source-integration")
    command = ["gh", "workflow", "run", workflow, "--ref", ref, "-f", "reason=handoff"]
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    last_detail = "unknown dispatch error"
    for attempt in range(1, max_attempts + 1):
        try:
            result = run(command, check=False, capture_output=True, text=True)
            if result.returncode == 0:
                return (result.stdout or "").strip()
            last_detail = (result.stderr or result.stdout or last_detail).strip()
        except (OSError, subprocess.SubprocessError) as exc:
            last_detail = str(exc).strip() or last_detail

        if attempt < max_attempts:
            sleep(min(2 ** (attempt - 1), 8))

    raise RuntimeError(
        "Successor dispatch failed after "
        f"{max_attempts} attempts. The queue remains persisted for recovery. "
        f"Details: {last_detail[:500]}"
    )


def _load_public_source_config():
    path = Path("config/public_sources.json")
    with path.open("r", encoding="utf-8") as handle:
        config = json.load(handle)
    if not isinstance(config.get("sources"), list):
        raise RuntimeError("public source configuration is missing sources")
    return config


def _schedule_due_source_tasks(
    scheduler, task_manager, sources, registered_worker_ids, now=None
):
    """Queue at most one bounded task for each source that is due."""
    current = now or datetime.now(timezone.utc)
    minute_bucket = current.astimezone(timezone.utc).strftime("%Y%m%d%H%M")
    due_ids = set(scheduler.due_sources(current))
    # A source poll is a network request. Do not enqueue another source while
    # any previously scheduled source task is still pending/running/retrying.
    for state in scheduler.get_all().values():
        active_id = state.get("active_task_id")
        if not active_id:
            continue
        active_task = task_manager.get_task(active_id)
        if active_task and active_task.get("status") in {"PENDING", "RUNNING", "RETRY"}:
            return []
    created = []
    for source in sources:
        source_id = source["id"]
        worker_id = source.get("worker_id")
        if source_id not in due_ids or worker_id not in registered_worker_ids:
            continue
        state = scheduler.get(source_id)
        if state.get("active_task_id"):
            existing = task_manager.get_task(state["active_task_id"])
            if existing and existing.get("status") in {"PENDING", "RUNNING", "RETRY"}:
                continue
        payload_data = {
            "limit": min(int(source.get("max_items_per_poll", 100)), 100),
        }
        # A configured stream-with-poll-fallback source must actually enter
        # the worker's streaming path; the worker owns bounded poll fallback.
        if source.get("mode") == "stream_with_poll_fallback":
            payload_data["mode"] = "stream"
        elif source.get("mode") in {"poll", "stream"}:
            payload_data["mode"] = source["mode"]
        if source_id == "hacker_news":
            payload_data["query"] = source.get("query", "automation")
        elif source_id == "stack_exchange":
            payload_data["site"] = source.get("site", "stackoverflow")
            payload_data["query"] = source.get("query", "automation workflow manual process")
            payload_data["tags"] = source.get("tags", [])
        elif source_id == "github_issues":
            payload_data["query"] = source.get(
                "query",
                '(automation OR workflow OR "manual process" OR "data entry")',
            )
            payload_data["page"] = int(state.get("github_search_page") or 1)
            if payload_data["page"] > 1 or state.get("github_search_since"):
                payload_data["since"] = state.get("github_search_since")
                payload_data["scan_until"] = state.get("github_search_until")
            else:
                pending_windows = state.get("github_search_pending_windows") or []
                if pending_windows:
                    active_window = pending_windows[0]
                    payload_data["since"] = active_window["since"]
                    payload_data["scan_until"] = active_window["until"]
                else:
                    cursor_value = state.get("last_cursor")
                    overlap = int(source.get("overlap_window_seconds", 120))
                    start_epoch = (
                        max(0, int(cursor_value) - overlap)
                        if cursor_value is not None
                        else max(0, int(current.timestamp()) - 30 * 86400)
                    )
                    payload_data["since"] = datetime.fromtimestamp(
                        start_epoch, timezone.utc
                    ).isoformat().replace("+00:00", "Z")
                    payload_data["scan_until"] = current.astimezone(
                        timezone.utc
                    ).isoformat().replace("+00:00", "Z")
        cursor = state.get("last_cursor")
        if cursor is not None:
            overlap = int(source.get("overlap_window_seconds", 120))
            if source_id == "hacker_news":
                payload_data["after"] = max(0, int(cursor) - overlap)
            elif source_id == "stack_exchange":
                payload_data["fromdate"] = max(0, int(cursor) - overlap)
            elif source_id == "devto":
                # DEV.to exposes a newest-first page, not a published_after filter.
                # Re-scan a small timestamp overlap and rely on source-ID dedupe.
                payload_data["cursor_floor"] = int(cursor)
                payload_data["cursor"] = max(0, int(cursor) - overlap)
            elif source_id == "discourse":
                # Continue the server-provided latest-feed pagination URL.
                payload_data["cursor_floor"] = int(cursor)
                payload_data["continuation_url"] = state.get("continuation")
            elif source_id == "lemmy":
                # Lemmy v0.19+ returns an opaque next_page cursor. Persist and
                # replay it unchanged; timestamps remain a monotonic floor.
                payload_data["cursor_floor"] = int(cursor)
                payload_data["page_cursor"] = state.get("continuation")
            elif source_id != "github_issues":
                payload_data["cursor"] = cursor
        task = task_manager.create_task(
            task_type=worker_id,
            payload={"worker_id": worker_id, "data": payload_data},
            priority=5,
            idempotency_key=f"public-source:{source_id}:{minute_bucket}",
        )
        scheduler.record_task_scheduled(source_id, task["task_id"])
        created.append((source_id, task["task_id"]))
        # Exactly one source task per scheduler cycle; the next source is
        # considered only after this task has completed and been reconciled.
        break
    return created


def _record_source_task_outcomes(scheduler, task_manager, scheduled_tasks=None, now=None):
    """Reconcile persisted in-flight tasks, including retries from earlier cycles."""
    scheduled_by_source = dict(scheduled_tasks or [])
    current_time = now or datetime.now(timezone.utc)
    for source_id, state in scheduler.get_all().items():
        task_id = state.get("active_task_id") or scheduled_by_source.get(source_id)
        if not task_id:
            continue
        task = task_manager.get_task(task_id)
        if not task:
            continue
        status = task.get("status")
        if status == "SUCCESS":
            result = task.get("result") or {}
            if result.get("poll_status") == "RATE_LIMITED":
                # A handled throttle is a successful task execution but not a
                # successful source poll. Persist provider backoff and do not
                # advance that source's cursor.
                status_code = int(result.get("http_status") or 429)
                error_message = (
                    f"Stack Exchange API rate limited the poll (HTTP {status_code})"
                    if source_id == "stack_exchange"
                    else f"{source_id} source rate limited the poll (HTTP {status_code})"
                )
                scheduler.record_failure(
                    source_id,
                    error_message,
                    retry_after_seconds=max(0, int(result.get("backoff_seconds") or 0)),
                    task_id=task_id,
                    now=current_time,
                )
            elif result.get("not_modified") is True:
                scheduler.record_not_modified(source_id, now=current_time)
            elif source_id == "github_issues":
                page = int(result.get("page") or 1)
                scan_since = result.get("scan_since")
                scan_until = result.get("scan_until")
                max_seen = max(
                    int(state.get("github_search_max_updated_at") or 0),
                    int(result.get("max_updated_at_epoch") or 0),
                ) or None
                pending = list(state.get("github_search_pending_windows") or [])
                current_window = {"since": scan_since, "until": scan_until}
                if pending and pending[0] == current_window:
                    pending.pop(0)

                total = int(result.get("total_count") or 0)
                limit = max(1, int(result.get("requested") or 1))
                incomplete_results = result.get("incomplete_results") is True
                needs_more = (
                    incomplete_results
                    or result.get("scan_complete") is False
                )
                if incomplete_results and page < 10:
                    # Search API explicitly warns that its result set may be
                    # incomplete. Do not advance to the next page: retry this
                    # exact page/window on the next source interval. Advancing
                    # here could permanently skip items omitted from this page.
                    scheduler.record_pagination_progress(
                        source_id, page, scan_since, scan_until,
                        max_updated_at_epoch=max_seen,
                        pending_windows=[current_window] + pending,
                        task_id=task_id, now=current_time,
                        incomplete_retry=True,
                    )
                elif needs_more and page >= 10:
                    start = datetime.fromisoformat(scan_since.replace("Z", "+00:00"))
                    end = datetime.fromisoformat(scan_until.replace("Z", "+00:00"))
                    span = (end - start).total_seconds()
                    if span <= 2:
                        scheduler.record_failure(
                            source_id,
                            "GitHub Search window is too narrow to split safely",
                            task_id=task_id,
                            now=current_time,
                        )
                    else:
                        midpoint = start + (end - start) / 2
                        left = {
                            "since": start.isoformat().replace("+00:00", "Z"),
                            "until": midpoint.isoformat().replace("+00:00", "Z"),
                        }
                        right = {
                            "since": midpoint.isoformat().replace("+00:00", "Z"),
                            "until": end.isoformat().replace("+00:00", "Z"),
                        }
                        pending = [left, right] + pending
                        scheduler.record_pagination_progress(
                            source_id, 1, left["since"], left["until"],
                            max_updated_at_epoch=max_seen,
                            pending_windows=pending, task_id=task_id,
                            now=current_time,
                        )
                elif needs_more:
                    scheduler.record_pagination_progress(
                        source_id, page + 1, scan_since, scan_until,
                        max_updated_at_epoch=max_seen,
                        pending_windows=[current_window] + pending,
                        task_id=task_id, now=current_time,
                    )
                elif pending:
                    next_window = pending[0]
                    scheduler.record_pagination_progress(
                        source_id, 1, next_window["since"], next_window["until"],
                        max_updated_at_epoch=max_seen,
                        pending_windows=pending, task_id=task_id,
                        now=current_time,
                    )
                else:
                    scheduler.record_success(
                        source_id,
                        cursor=max_seen,
                        etag=result.get("etag"),
                        last_modified=result.get("last_modified"),
                        status_code=int(result.get("status_code", 200)),
                        request_count=int(result.get("request_count", 1)),
                        task_id=task_id,
                        now=current_time,
                    )
            elif source_id in {"discourse", "lemmy"}:
                cursor = max(
                    int(state.get("last_cursor") or 0),
                    int(result.get("max_creation_date") or 0),
                ) or None
                scheduler.record_success(
                    source_id,
                    cursor=cursor,
                    etag=result.get("etag"),
                    last_modified=result.get("last_modified"),
                    status_code=int(result.get("status_code", 200)),
                    request_count=int(result.get("request_count", 1)),
                    task_id=task_id,
                    now=current_time,
                    continuation=(
                        result.get("next_page_url")
                        if source_id == "discourse"
                        else result.get("next_page_cursor")
                    ),
                )
            else:
                if source_id == "github_issues":
                    cursor = result.get("max_updated_at_epoch")
                elif source_id == "stack_exchange":
                    cursor = result.get("max_creation_date")
                elif source_id == "mastodon":
                    # Mastodon incremental timeline requests require a status ID,
                    # not a publication timestamp.
                    cursor = result.get("max_status_id")
                else:
                    # Older workers return max_creation_date; HN returns
                    # max_created_at_i.
                    cursor = result.get(
                        "max_created_at_i", result.get("max_creation_date")
                    )
                scheduler.record_success(
                    source_id,
                    cursor=cursor,
                    etag=result.get("etag"),
                    last_modified=result.get("last_modified"),
                    status_code=int(result.get("status_code", 200)),
                    request_count=int(result.get("request_count", 1)),
                    task_id=task_id,
                    now=current_time,
                    retry_after_seconds=(
                        max(0, int(result.get("backoff_seconds") or 0))
                        if result.get("backoff_seconds") is not None else None
                    ),
                )
        elif status in {"FAILED", "DEAD_LETTER"}:
            history = task.get("history") or []
            details = history[-1].get("details") if history else {}
            error = (details or {}).get("error") or f"collector task ended in {status}"
            scheduler.record_failure(
                source_id, str(error), task_id=task_id,
                now=current_time
            )
        # PENDING/RUNNING/RETRY retain the active task link. A retry may
        # complete in a later scheduler cycle; never advance its cursor early.


def _seconds_until_next_source(scheduler, now=None):
    current = now or datetime.now(timezone.utc)
    current = current.astimezone(timezone.utc)
    states = scheduler.get_all().values()
    deadlines = []
    for state in states:
        if not state.get("enabled", True):
            continue
        due_at = state.get("retry_after") or state.get("next_due_at")
        if due_at:
            parsed = datetime.fromisoformat(due_at.replace("Z", "+00:00"))
            deadlines.append(parsed.astimezone(timezone.utc))
        else:
            return 0
    if not deadlines:
        return 60
    return max(0, int((min(deadlines) - current).total_seconds()))


def _ensure_collector_tasks(task_manager, registered_worker_ids):
    """Legacy helper retained for compatibility; source polling no longer calls it."""
    bucket = datetime.now(timezone.utc).strftime("%Y%m%d%H")
    created = []
    for worker_id in sorted(registered_worker_ids):
        task = task_manager.create_task(
            task_type=worker_id,
            payload={"worker_id": worker_id, "data": {"limit": 30}},
            priority=5,
            idempotency_key=f"scheduled-collector:{worker_id}:{bucket}",
        )
        created.append(task["task_id"])
    return created


def _require_approved_workers_registered(expected_worker_ids, registration):
    """Fail closed when any explicitly approved worker could not initialize."""
    expected = set(expected_worker_ids)
    registered = set((registration.get("workers") or {}).keys())
    missing = sorted(expected - registered)
    if missing:
        raise RuntimeError(
            "Approved workers failed to register; refusing partial collection: "
            + ", ".join(missing)
        )


def _task_status_counts(task_manager):
    """Return task counts without exposing task payloads or source content."""
    statuses = ("PENDING", "RUNNING", "SUCCESS", "FAILED", "RETRY", "DEAD_LETTER")
    return {
        status.lower(): len(task_manager.list_tasks(status=status))
        for status in statuses
    }


def _log_execution_summary(result):
    execution = result.get("execution_results") or {}
    if not isinstance(execution, dict):
        print("runner_execution_summary=unavailable")
        return
    for result_type in ("pending_results", "retry_results"):
        items = execution.get(result_type) or []
        counts = {}
        saved_total = 0
        for item in items:
            status = str(item.get("status", "UNKNOWN"))
            counts[status] = counts.get(status, 0) + 1
            worker_result = item.get("result")
            if isinstance(worker_result, dict):
                saved = worker_result.get("saved")
                if isinstance(saved, int):
                    saved_total += saved
        diagnostic_totals = {}
        for item in items:
            worker_result = item.get("result")
            if not isinstance(worker_result, dict):
                continue
            for field in ("markdown_url_inputs", "normalized_url_outputs"):
                value = worker_result.get(field)
                if isinstance(value, int):
                    diagnostic_totals[field] = diagnostic_totals.get(field, 0) + value
        diagnostic_text = " ".join(
            f"{field}={value}" for field, value in sorted(diagnostic_totals.items())
        )
        print(
            f"runner_{result_type}_count={len(items)} "
            f"status_counts={counts} source_records_saved={saved_total} "
            f"{diagnostic_text}".rstrip()
        )


def run_session():
    runtime = ArchitectureRuntime.from_environment()
    successor_needed = False
    dispatch_output = None
    try:
        runtime.initialize()
        runtime._require_runner_lease()
        session_state = runtime.session_manager.get_state()
        print(
            "runner_global_lease_valid=true "
            f"session_generation={session_state.get('generation')} "
            f"session_status={session_state.get('status')}"
        )
        registrar = AutomaticRegistrar(runtime)
        registration = registrar.register_all(
            context={
                "storage": runtime.task_storage,
                "github_run_id": os.environ.get("GITHUB_RUN_ID"),
                "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            }
        )

        # Do not silently run a partial source set when an approved worker
        # fails to initialize (for example, missing Reddit credentials).
        _require_approved_workers_registered(
            registrar.approvals["approved_worker_ids"],
            registration,
        )

        source_config = _load_public_source_config()
        lease_manager = getattr(runtime, "runner_lease_manager", None)
        runner_fencing_context = (
            lease_manager.fencing_context()
            if lease_manager is not None else None
        )
        scheduler_storage = runtime.task_storage
        scheduler_supported = (
            callable(getattr(scheduler_storage, "atomic_update", None))
            or callable(getattr(scheduler_storage, "fenced_atomic_update", None))
        )
        scheduler = (
            PublicSourceSchedulerState(
                scheduler_storage,
                fencing_context=(
                    runner_fencing_context
                    if callable(getattr(scheduler_storage, "fenced_atomic_update", None))
                    else None
                ),
            )
            if scheduler_supported else None
        )
        active_sources = [
            source for source in source_config["sources"]
            if source.get("worker_id") in registration["workers"]
        ]
        if scheduler is not None:
            scheduler.register_sources(active_sources)
        configured_worker_ids = {
            source.get("worker_id") for source in source_config["sources"]
        }
        unavailable_workers = sorted(
            worker_id for worker_id in configured_worker_ids
            if worker_id not in registration["workers"]
        )
        print(
            "runner_scheduler_enabled_sources="
            f"{sorted(source['id'] for source in active_sources)} "
            f"not_yet_registered_workers={unavailable_workers}"
        )
        print(
            f"runner_registration plugins={registration['plugin_count']} "
            f"workers={registration['worker_count']} "
            f"registration_errors={registration['error_count']}"
        )
        print(
            f"runner_worker_ids={sorted(registration['workers'].keys())} "
            f"collector_tasks_seeded=scheduled_by_due_time"
        )
        print(f"runner_task_status_before={_task_status_counts(runtime.task_manager)}")

        while True:
            should_handoff = getattr(runtime.session_manager, "should_handoff", None)
            if callable(should_handoff) and lease_manager is not None and should_handoff(lease_manager.owner):
                # Keep the successor chain alive even when the queue is empty:
                # the next runner resumes the persisted source schedule.
                successor_needed = True
                break

            scheduled_tasks = (
                _schedule_due_source_tasks(
                    scheduler,
                    runtime.task_manager,
                    active_sources,
                    set(registration["workers"].keys()),
                )
                if scheduler is not None else []
            )
            if scheduled_tasks:
                print(
                    "runner_source_tasks_scheduled="
                    f"{[(source_id, task_id) for source_id, task_id in scheduled_tasks]}"
                )

            result = runtime.run_once()
            _log_execution_summary(result)
            if scheduler is not None:
                _record_source_task_outcomes(
                    scheduler, runtime.task_manager, scheduled_tasks
                )
            print(f"runner_task_status_after={_task_status_counts(runtime.task_manager)}")
            checkpoint_state = runtime.session_manager.get_state()
            checkpoint = checkpoint_state.get("checkpoint") or {}
            print(
                f"runner_checkpoint_persisted={bool(checkpoint)} "
                f"checkpoint_updated_at={checkpoint_state.get('updated_at')}"
            )
            if result.get("handoff_required"):
                successor_needed = (
                    True if scheduler is not None
                    else _pending_work(runtime.task_manager, getattr(runtime, "lease_storage", None))
                )
                break

            pending_after = _pending_work(
                runtime.task_manager, getattr(runtime, "lease_storage", None)
            )
            if pending_after:
                execution = result.get("execution_results") or {}
                pending_results = execution.get("pending_results", [])
                retry_results = execution.get("retry_results", [])
                if (
                    not pending_results and not retry_results
                ) or (
                    pending_results
                    and all(item.get("status") == "LEASE_UNAVAILABLE" for item in pending_results)
                ):
                    time.sleep(15)
                continue

            wait_seconds = (
                _seconds_until_next_source(scheduler)
                if scheduler is not None else 15
            )
            # Short sleeps let the session handoff deadline and lease state
            # be checked frequently without issuing any source API request.
            time.sleep(max(1, min(wait_seconds or 1, 15)))

    finally:
        # Preserve the original startup/execution exception if cleanup also
        # fails. A missing session is expected when lease acquisition is denied.
        active_error = sys.exc_info()[1]
        try:
            runtime.shutdown()
        except Exception as shutdown_error:
            if active_error is None:
                raise
            print(
                "runner_shutdown_failed_during_error="
                f"{type(shutdown_error).__name__}",
                file=sys.stderr,
            )

        session_manager = getattr(runtime, "session_manager", None)
        if session_manager is None:
            print("runner_session_final_status=unavailable reason=session_not_started")
        else:
            try:
                final_session_state = session_manager.get_state()
            except Exception as state_error:
                print(
                    "runner_session_final_status=unavailable "
                    f"state_read_error={type(state_error).__name__}"
                )
            else:
                if final_session_state is None:
                    print("runner_session_final_status=unavailable reason=no_persisted_state")
                else:
                    print(
                        f"runner_session_final_status={final_session_state.get('status')} "
                        f"queue_pending={final_session_state.get('queue_pending', False)}"
                    )

    if successor_needed:
        dispatch_output = _dispatch_successor()
    return {"successor_requested": successor_needed, "dispatch_output": dispatch_output}


if __name__ == "__main__":
    try:
        result = run_session()
        print(f"runner_session_completed successor_requested={result['successor_requested']}")
        if result["dispatch_output"]:
            print(result["dispatch_output"])
    except Exception as exc:
        print(f"runner_session_failed: {exc}", file=sys.stderr)
        raise

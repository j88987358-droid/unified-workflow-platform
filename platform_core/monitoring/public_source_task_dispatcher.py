"""Dispatch due public-source polls as idempotent runtime tasks.

Call dispatch_due only while holding the global runner lease. The dispatcher
reuses an already-active task for a source, covering a crash after task creation
but before the scheduler's pending-task marker is written.
"""


class PublicSourceTaskDispatcher:
    ACTIVE_STATUSES = {"PENDING", "RUNNING", "RETRY"}

    def __init__(self, scheduler, task_manager, priority=5):
        if scheduler is None or task_manager is None:
            raise ValueError("scheduler and task_manager are required")
        if not callable(getattr(task_manager, "create_task", None)):
            raise TypeError("task_manager must implement create_task")
        if not callable(getattr(task_manager, "list_tasks", None)):
            raise TypeError("task_manager must implement list_tasks")
        self.scheduler = scheduler
        self.task_manager = task_manager
        self.priority = priority

    def _active_task_for_source(self, source_id, worker_id):
        for task in self.task_manager.list_tasks():
            payload = task.get("payload") or {}
            data = payload.get("data") or {}
            if (
                task.get("task_type") == worker_id
                and payload.get("worker_id") == worker_id
                and data.get("public_source_id") == source_id
                and task.get("status") in self.ACTIVE_STATUSES
            ):
                return task
        return None

    def dispatch_due(self, max_sources=7, now=None):
        if type(max_sources) is not int or max_sources < 1:
            raise ValueError("max_sources must be a positive integer")
        dispatched = []
        for source in self.scheduler.due_sources(now=now)[:max_sources]:
            source_id = source["id"]
            worker_id = source["worker_id"]
            state = self.scheduler.get_state(source_id)
            task = self._active_task_for_source(source_id, worker_id)
            reused = task is not None
            if task is None:
                task = self.task_manager.create_task(
                    task_type=worker_id,
                    payload={
                        "worker_id": worker_id,
                        "data": {
                            **source,
                            "public_source_id": source_id,
                            "source_config": source,
                            "checkpoint": {
                                key: state[key]
                                for key in (
                                    "cursor", "next_cursor", "since",
                                    "fromdate", "created_at_i", "max_created_at_i",
                                    "max_updated_at_epoch",
                                    "max_creation_date", "last_status_id",
                                    "etag", "last_modified", "last_event_id",
                                )
                                if key in state
                            },
                            **{
                                key: state[key]
                                for key in (
                                    "cursor", "next_cursor", "since",
                                    "fromdate", "created_at_i",
                                    "max_updated_at_epoch",
                                    "max_creation_date", "last_status_id",
                                    "etag", "last_modified", "last_event_id",
                                )
                                if key in state
                            },
                            **({"since": state.get("max_updated_at_epoch")} if state.get("max_updated_at_epoch") is not None and state.get("since") is None else {}),
                            **({"fromdate": state.get("max_creation_date")} if state.get("max_creation_date") is not None and state.get("fromdate") is None else {}),
                            **({"after": state.get("max_created_at_i", state.get("created_at_i"))} if state.get("max_created_at_i", state.get("created_at_i")) is not None else {}),
                        },
                    },
                    priority=self.priority,
                )
            task_id = task["task_id"]
            pending_id = self.scheduler.get_state(source_id).get("pending_task_id")
            if pending_id is None:
                self.scheduler.mark_dispatched(source_id, task_id)
            elif pending_id != task_id:
                raise RuntimeError(
                    f"pending task mismatch for source {source_id}: {pending_id}"
                )
            dispatched.append({
                "source_id": source_id,
                "task_id": task_id,
                "status": task["status"],
                "reused": reused,
            })
        return dispatched

    def reconcile_pending(self):
        tasks = {
            task.get("task_id"): task
            for task in self.task_manager.list_tasks()
        }
        reconciled = []
        for source_id in self.scheduler.sources:
            state = self.scheduler.get_state(source_id)
            task_id = state.get("pending_task_id")
            if not task_id:
                continue
            task = tasks.get(task_id)
            if task is None or task.get("status") not in self.ACTIVE_STATUSES:
                self.scheduler.clear_dispatch(source_id, task_id)
                reconciled.append({
                    "source_id": source_id,
                    "task_id": task_id,
                    "action": "cleared",
                })
        return reconciled

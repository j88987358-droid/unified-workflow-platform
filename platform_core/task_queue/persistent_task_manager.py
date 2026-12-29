from copy import deepcopy
from datetime import datetime, timezone
from uuid import uuid4


class PersistentTaskManager:
    STORAGE_KEY = "task_queue:tasks"
    ALLOWED_STATUSES = {
        "PENDING", "RUNNING", "SUCCESS", "FAILED", "RETRY", "DEAD_LETTER",
    }

    def __init__(self, storage):
        if storage is None:
            raise ValueError("Storage is required")
        self.storage = storage

    @staticmethod
    def _empty_state():
        return {"tasks": {}, "idempotency": {}}

    def _load(self):
        data = self.storage.get(self.STORAGE_KEY)
        if not isinstance(data, dict):
            return self._empty_state()
        data = deepcopy(data)
        data.setdefault("tasks", {})
        data.setdefault("idempotency", {})
        return data

    def _mutate(self, updater):
        fenced_update = getattr(self.storage, "fenced_atomic_update_current", None)
        if callable(fenced_update):
            return fenced_update(self.STORAGE_KEY, updater)
        atomic_update = getattr(self.storage, "atomic_update", None)
        if callable(atomic_update):
            return atomic_update(self.STORAGE_KEY, updater)
        # Simple in-memory stores are used only by isolated unit tests.
        updated = updater(self.storage.get(self.STORAGE_KEY))
        self.storage.set(self.STORAGE_KEY, updated)
        return updated

    def create_task(self, task_type, payload=None, priority=5, idempotency_key=None):
        if not isinstance(task_type, str) or not task_type:
            raise ValueError("task_type is required")
        if not isinstance(priority, int):
            raise ValueError("priority must be an integer")
        created = {}

        def update(current):
            data = deepcopy(current) if isinstance(current, dict) else self._empty_state()
            data.setdefault("tasks", {})
            data.setdefault("idempotency", {})
            if idempotency_key is not None:
                existing_id = data["idempotency"].get(idempotency_key)
                existing = data["tasks"].get(existing_id) if existing_id else None
                if existing:
                    created["task"] = deepcopy(existing)
                    return data
            now = datetime.now(timezone.utc).isoformat()
            task_id = str(uuid4())
            task = {
                "task_id": task_id, "task_type": task_type,
                "payload": deepcopy(payload or {}), "priority": priority,
                "status": "PENDING", "retry_count": 0,
                "created_at": now, "updated_at": now,
                "idempotency_key": idempotency_key,
            }
            data["tasks"][task_id] = task
            if idempotency_key is not None:
                data["idempotency"][idempotency_key] = task_id
            created["task"] = deepcopy(task)
            return data

        self._mutate(update)
        return deepcopy(created["task"])

    def get_task(self, task_id):
        task = self._load()["tasks"].get(task_id)
        return deepcopy(task) if task else None

    def update_task_fields(self, task_id, fields):
        if not isinstance(fields, dict):
            raise TypeError("fields must be a dictionary")
        updated = {}

        def update(current):
            data = deepcopy(current) if isinstance(current, dict) else self._empty_state()
            data.setdefault("tasks", {})
            task = data["tasks"].get(task_id)
            if task is None:
                raise KeyError(task_id)
            task.update(deepcopy(fields))
            task["updated_at"] = datetime.now(timezone.utc).isoformat()
            updated["task"] = deepcopy(task)
            return data

        self._mutate(update)
        return deepcopy(updated["task"])

    def update_status(self, task_id, status):
        if status not in self.ALLOWED_STATUSES:
            raise ValueError("Invalid task status")
        updated = {}

        def update(current):
            data = deepcopy(current) if isinstance(current, dict) else self._empty_state()
            data.setdefault("tasks", {})
            task = data["tasks"].get(task_id)
            if task is None:
                raise KeyError(task_id)
            task["status"] = status
            task["updated_at"] = datetime.now(timezone.utc).isoformat()
            updated["task"] = deepcopy(task)
            return data

        self._mutate(update)
        return deepcopy(updated["task"])

    def list_tasks(self, status=None):
        tasks = list(self._load()["tasks"].values())
        if status is not None:
            tasks = [task for task in tasks if task["status"] == status]
        tasks.sort(key=lambda task: (task["priority"], task["created_at"]))
        return deepcopy(tasks)

    def get_next_pending_task(self):
        pending = self.list_tasks(status="PENDING")
        return pending[0] if pending else None

    def delete_task(self, task_id):
        deleted = {"value": False}

        def update(current):
            data = deepcopy(current) if isinstance(current, dict) else self._empty_state()
            data.setdefault("tasks", {})
            data.setdefault("idempotency", {})
            task = data["tasks"].pop(task_id, None)
            if task is None:
                return data
            key = task.get("idempotency_key")
            if key is not None:
                data["idempotency"].pop(key, None)
            deleted["value"] = True
            return data

        self._mutate(update)
        return deleted["value"]

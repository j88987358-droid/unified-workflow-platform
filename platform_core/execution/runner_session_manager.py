"""Durable time-budget and checkpoint state for a single GitHub runner session."""

import time
from copy import deepcopy


class RunnerSessionManager:
    """Persist a runner's execution window and resumable checkpoint.

    The global runner lease remains the authority for mutual exclusion. This
    manager records session progress and decides when to hand off safely.
    """

    def __init__(
        self,
        storage,
        max_runtime_seconds=19800,
        safety_margin_seconds=300,
        clock=None,
        namespace="runner_session",
        fencing_context=None,
    ):
        if storage is None or not callable(getattr(storage, "atomic_update", None)):
            raise TypeError("storage with atomic_update is required")
        if max_runtime_seconds <= 0:
            raise ValueError("max_runtime_seconds must be positive")
        if safety_margin_seconds < 0 or safety_margin_seconds >= max_runtime_seconds:
            raise ValueError("safety_margin_seconds must be non-negative and less than max runtime")
        if not namespace:
            raise ValueError("namespace is required")

        self.storage = storage
        self.max_runtime_seconds = int(max_runtime_seconds)
        self.safety_margin_seconds = int(safety_margin_seconds)
        self.clock = clock or time.time
        self.storage_key = f"{namespace}:state"
        self.fencing_context = fencing_context

    def _atomic_update(self, updater):
        if self.fencing_context is not None:
            owner, fencing_token = self.fencing_context
            fenced = getattr(self.storage, "fenced_atomic_update", None)
            if not callable(fenced):
                raise RuntimeError("Storage does not support server-enforced runner fencing")
            return fenced(self.storage_key, updater, owner, fencing_token)
        return self.storage.atomic_update(self.storage_key, updater)

    def start(self, run_id, owner, allow_takeover=False):
        if not run_id or not owner:
            raise ValueError("run_id and owner are required")
        now = float(self.clock())
        result = {}

        def update(current):
            current = current if isinstance(current, dict) else {}
            if (
                current.get("status") in {"RUNNING", "HANDOFF_PENDING"}
                and current.get("owner") != owner
                and not allow_takeover
            ):
                raise RuntimeError(
                    "Another runner session is still active; takeover requires "
                    "the global runner lease to have been acquired first"
                )
            if current.get("status") == "RUNNING" and current.get("owner") == owner:
                result["state"] = current
                return current

            state = {
                "run_id": str(run_id),
                "owner": str(owner),
                "generation": int(current.get("generation", 0)) + 1,
                "status": "RUNNING",
                "started_at": now,
                "deadline_at": now + self.max_runtime_seconds,
                "handoff_at": now + self.max_runtime_seconds - self.safety_margin_seconds,
                "checkpoint": deepcopy(current.get("checkpoint")),
                "updated_at": now,
            }
            result["state"] = state
            return state

        self._atomic_update(update)
        return deepcopy(result["state"])

    def get_state(self):
        state = self.storage.get(self.storage_key)
        return deepcopy(state) if isinstance(state, dict) else None

    def checkpoint(self, owner, state):
        now = float(self.clock())
        result = {}

        def update(current):
            if not isinstance(current, dict) or current.get("owner") != owner:
                raise RuntimeError("Runner session ownership mismatch")
            if current.get("status") != "RUNNING":
                raise RuntimeError("Runner session is not active")
            current["checkpoint"] = deepcopy(state)
            current["updated_at"] = now
            result["state"] = current
            return current

        self.storage.atomic_update(self.storage_key, update)
        return deepcopy(result["state"])

    def should_handoff(self, owner):
        current = self.get_state()
        if not current or current.get("owner") != owner:
            raise RuntimeError("Runner session ownership mismatch")
        if current.get("status") != "RUNNING":
            return True
        return float(self.clock()) >= current["handoff_at"]

    def abort(self, owner, reason="runner_initialization_failed"):
        """Mark a failed session resumable so a replacement runner can start."""
        now = float(self.clock())
        result = {}

        def update(current):
            if not isinstance(current, dict) or current.get("owner") != owner:
                raise RuntimeError("Runner session ownership mismatch")
            current["status"] = "HANDOFF_PENDING"
            current["queue_pending"] = True
            current["last_error"] = str(reason)[:500]
            current["updated_at"] = now
            result["state"] = current
            return current

        self.storage.atomic_update(self.storage_key, update)
        return deepcopy(result["state"])

    def finish(self, owner, queue_pending):
        now = float(self.clock())
        result = {}

        def update(current):
            if not isinstance(current, dict) or current.get("owner") != owner:
                raise RuntimeError("Runner session ownership mismatch")
            if current.get("status") != "RUNNING":
                raise RuntimeError("Runner session is not active")
            current["status"] = "HANDOFF_PENDING" if queue_pending else "COMPLETED"
            current["queue_pending"] = bool(queue_pending)
            current["updated_at"] = now
            result["state"] = current
            return current

        self.storage.atomic_update(self.storage_key, update)
        return deepcopy(result["state"])

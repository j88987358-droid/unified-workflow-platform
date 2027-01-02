from copy import deepcopy
import threading
import time

from .base_storage import BaseStorage


class InMemoryStorage(BaseStorage):
    """Thread-safe, process-local storage and lease adapter.

    This adapter is intended for local development and tests. Its leases are
    not shared across processes or machines.
    """

    def __init__(self):
        self.data = {}
        self._leases = {}
        self._lock = threading.RLock()

    def get(self, key):
        with self._lock:
            return deepcopy(self.data.get(key))

    def set(self, key, value):
        with self._lock:
            self.data[key] = deepcopy(value)
        return True

    def delete(self, key):
        with self._lock:
            self.data.pop(key, None)
        return True

    def atomic_update(self, key, updater):
        """Atomically replace one value using an updater under the storage lock."""
        if not callable(updater):
            raise TypeError("updater must be callable")
        with self._lock:
            current = deepcopy(self.data.get(key))
            updated = updater(current)
            self.data[key] = deepcopy(updated)
            return deepcopy(updated)

    def lease_start(self, task_id, owner, lease_seconds=180):
        if not task_id or not owner or lease_seconds <= 0:
            raise ValueError("task_id, owner and positive lease_seconds are required")

        now = time.time()
        with self._lock:
            current = self._leases.get(task_id)
            if current and current["expires_at"] > now and current["owner"] != owner:
                return {
                    "success": False,
                    "valid": False,
                    "error": "LEASE_ALREADY_HELD",
                    "owner": current["owner"],
                    "expires_at": current["expires_at"],
                }

            expiry = now + lease_seconds
            self._leases[task_id] = {
                "owner": owner,
                "expires_at": expiry,
            }
            return {
                "success": True,
                "valid": True,
                "task_id": task_id,
                "owner": owner,
                "expires_at": expiry,
            }

    def lease_heartbeat(self, task_id, owner, lease_seconds=180):
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")

        now = time.time()
        with self._lock:
            current = self._leases.get(task_id)
            if not current or current["owner"] != owner or current["expires_at"] <= now:
                return {"success": False, "valid": False, "error": "LEASE_NOT_HELD"}

            current["expires_at"] = now + lease_seconds
            return {
                "success": True,
                "valid": True,
                "task_id": task_id,
                "owner": owner,
                "expires_at": current["expires_at"],
            }

    def lease_check(self, task_id, owner, lease_seconds=180):
        del lease_seconds
        now = time.time()
        with self._lock:
            current = self._leases.get(task_id)
            valid = bool(
                current
                and current["owner"] == owner
                and current["expires_at"] > now
            )
            return {
                "success": True,
                "valid": valid,
                "expires_at": current["expires_at"] if current else None,
            }

    def lease_inspect(self, task_id):
        """Return authoritative lease state without requiring its owner."""
        now = time.time()
        with self._lock:
            current = self._leases.get(task_id)
            if not current:
                return {"success": True, "active": False, "owner": None, "expires_at": None}
            active = current["expires_at"] > now
            if not active:
                self._leases.pop(task_id, None)
            return {
                "success": True,
                "active": active,
                "owner": current["owner"] if active else None,
                "expires_at": current["expires_at"],
            }

    def lease_release(self, task_id, owner, lease_seconds=180):
        del lease_seconds
        with self._lock:
            current = self._leases.get(task_id)
            if current and current["owner"] == owner:
                self._leases.pop(task_id, None)
                return {"success": True, "released": True}
            return {"success": True, "released": False}

    # Process-local equivalents of the production global runner lease API.
    # These methods are for local development/tests only; they do not
    # coordinate independent GitHub-hosted runners.
    def runner_lease_acquire(self, owner, lease_seconds=180):
        if not owner or lease_seconds < 1:
            raise ValueError("owner and positive lease_seconds are required")
        now = time.time()
        with self._lock:
            current = self.data.get("__global_runner_lease__")
            if current and current["expires_at"] > now and current["owner"] != owner:
                return {"success": True, "acquired": False, "error": "RUNNER_LEASE_ALREADY_HELD"}
            if current and current["expires_at"] > now and current["owner"] == owner:
                return {"success": True, "acquired": True, "owner": owner, "fencing_token": current["fencing_token"], "expires_at": current["expires_at"]}
            fencing = (current or {}).get("fencing_token", 0) + 1
            expiry = now + lease_seconds
            self.data["__global_runner_lease__"] = {"owner": owner, "expires_at": expiry, "fencing_token": fencing}
            return {"success": True, "acquired": True, "owner": owner, "fencing_token": fencing, "expires_at": expiry}

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        now = time.time()
        with self._lock:
            current = self.data.get("__global_runner_lease__")
            if not current or current["owner"] != owner or current["fencing_token"] != fencing_token or current["expires_at"] <= now:
                return {"success": True, "valid": False, "error": "RUNNER_LEASE_NOT_HELD"}
            current["expires_at"] = now + lease_seconds
            return {"success": True, "valid": True, "expires_at": current["expires_at"], "fencing_token": fencing_token}

    def runner_lease_check(self, owner, fencing_token):
        now = time.time()
        with self._lock:
            current = self.data.get("__global_runner_lease__")
            valid = bool(current and current["owner"] == owner and current["fencing_token"] == fencing_token and current["expires_at"] > now)
            return {"success": True, "valid": valid, "expires_at": current["expires_at"] if current else None}

    def runner_lease_release(self, owner, fencing_token):
        with self._lock:
            current = self.data.get("__global_runner_lease__")
            if current and current["owner"] == owner and current["fencing_token"] == fencing_token:
                # Keep the fencing generation after release. Deleting the record
                # would let the next runner reuse an old token and weaken stale
                # runner protection.
                current["owner"] = ""
                current["expires_at"] = 0
                return {"success": True, "released": True}
            return {"success": True, "released": False}

    @staticmethod
    def _monitor_record_identity(record, record_type):
        source = str(record["source"]).strip().lower()
        source_id = str(record["source_id"]).strip()
        source_instance = str(record.get("source_instance") or "").strip().lower()
        source_group = str(record.get("source_group") or "").strip().lower()

        # Match the production Apps Script key contract: an instance-scoped
        # record may also need its group/community to disambiguate local IDs.
        namespace_parts = tuple(part for part in (source_instance, source_group) if part)
        key = (record_type, source, *namespace_parts, source_id)
        namespace = ":".join(namespace_parts)
        record_key = f"{source}:{namespace}:{source_id}" if namespace else f"{source}:{source_id}"
        return key, record_key

    def monitor_upsert(self, record):
        key, record_key = self._monitor_record_identity(record, "monitor_item")
        with self._lock:
            inserted = key not in self.data
            self.data[key] = deepcopy(record)
            return {"success": True, "inserted": inserted, "record_key": record_key}

    def monitor_analysis_upsert(self, record):
        key, record_key = self._monitor_record_identity(record, "monitor_analysis")
        with self._lock:
            inserted = key not in self.data
            self.data[key] = deepcopy(record)
            return {"success": True, "inserted": inserted, "record_key": record_key}

from datetime import datetime, timezone


class CheckpointManager:
    _DELETED_MARKER = {"__uwp_checkpoint_deleted__": True}

    def __init__(self, storage, namespace="architecture"):
        self.storage = storage
        self.namespace = namespace

    def _key(self, name):
        return f"{self.namespace}:checkpoint:{name}"

    def _update(self, key, updater):
        fenced_update = getattr(self.storage, "fenced_atomic_update_current", None)
        if callable(fenced_update):
            # Apps Script-backed persistence must never fall back to unfenced writes.
            return fenced_update(key, updater)

        atomic_update = getattr(self.storage, "atomic_update", None)
        if callable(atomic_update):
            return atomic_update(key, updater)

        # Lightweight in-memory stores remain supported for isolated unit tests.
        updated = updater(self.storage.get(key))
        self.storage.set(key, updated)
        return updated

    def save(self, name, state):
        payload = {
            "state": state,
            "saved_at": datetime.now(timezone.utc).isoformat(),
        }
        self._update(self._key(name), lambda _current: payload)
        return payload

    def load(self, name):
        value = self.storage.get(self._key(name))
        if value == self._DELETED_MARKER:
            return None
        return value

    def delete(self, name):
        key = self._key(name)
        fenced_update = getattr(self.storage, "fenced_atomic_update_current", None)
        if callable(fenced_update):
            # A fenced tombstone provides logical deletion without an unfenced DELETE API.
            self._update(key, lambda _current: dict(self._DELETED_MARKER))
            return True

        return self.storage.delete(key)

from datetime import datetime, timezone

class CheckpointManager:

    def __init__(self, storage, namespace="architecture", fencing_context=None):
        self.storage = storage
        self.namespace = namespace
        self.fencing_context = fencing_context

    def save(self, name, state):
        payload = {
            "state": state,
            "saved_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }
        key = f"{self.namespace}:checkpoint:{name}"
        if self.fencing_context is not None:
            owner, fencing_token = self.fencing_context
            fenced = getattr(self.storage, "fenced_atomic_update", None)
            if not callable(fenced):
                raise RuntimeError("Storage does not support server-enforced runner fencing")
            return fenced(key, lambda _current: payload, owner, fencing_token)
        return self.storage.set(key, payload)

    def load(self, name):
        return self.storage.get(
            f"{self.namespace}:checkpoint:{name}"
        )

    def delete(self, name):
        key = f"{self.namespace}:checkpoint:{name}"
        if self.fencing_context is not None:
            owner, fencing_token = self.fencing_context
            fenced = getattr(self.storage, "fenced_atomic_update", None)
            if not callable(fenced):
                raise RuntimeError("Storage does not support server-enforced runner fencing")
            return fenced(key, lambda _current: None, owner, fencing_token)
        return self.storage.delete(key)

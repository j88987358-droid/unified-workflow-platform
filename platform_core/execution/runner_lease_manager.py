import threading
import uuid


class RunnerLeaseManager:
    """Coordinates one active platform runner through shared persistent storage."""

    def __init__(self, storage, lease_seconds=180, heartbeat_interval=60, owner=None):
        if storage is None:
            raise ValueError("Storage is required")
        if lease_seconds < 30:
            raise ValueError("Lease duration must be at least 30 seconds")
        if heartbeat_interval <= 0 or heartbeat_interval >= lease_seconds:
            raise ValueError("Heartbeat interval must be positive and shorter than lease duration")

        required = (
            "runner_lease_acquire",
            "runner_lease_heartbeat",
            "runner_lease_check",
            "runner_lease_release",
        )
        missing = [name for name in required if not callable(getattr(storage, name, None))]
        if missing:
            raise TypeError("Runner lease storage is missing methods: " + ", ".join(missing))

        self.storage = storage
        self.lease_seconds = lease_seconds
        self.heartbeat_interval = heartbeat_interval
        self.owner = owner or f"runner-{uuid.uuid4().hex}"
        self.fencing_token = None
        self._stop = threading.Event()
        self._thread = None
        self._error = None
        self._started = False

    def acquire(self):
        if self._started:
            raise RuntimeError("Global runner lease is already held by this manager")
        result = self.storage.runner_lease_acquire(self.owner, self.lease_seconds)
        if not result.get("acquired"):
            raise RuntimeError("Another runner currently holds the global runner lease")
        self.fencing_token = result.get("fencing_token")
        # bool is a subclass of int in Python; require an actual positive integer.
        # Do not coerce a malformed token or fall back to owner-only release:
        # release must verify the fence to avoid affecting a newer lease. If
        # the acquired token is unidentifiable, fail closed and let it expire.
        if type(self.fencing_token) is not int or self.fencing_token < 1:
            raise RuntimeError("Global runner lease returned an invalid fencing token")

        self._stop.clear()
        self._error = None
        self._thread = threading.Thread(
            target=self._heartbeat_loop,
            name="global-runner-lease-heartbeat",
            daemon=True,
        )
        try:
            self._thread.start()
        except Exception:
            self._thread = None
            self.storage.runner_lease_release(self.owner, self.fencing_token)
            self.fencing_token = None
            raise
        self._started = True
        return result

    def _heartbeat_loop(self):
        while not self._stop.wait(self.heartbeat_interval):
            try:
                result = self.storage.runner_lease_heartbeat(
                    self.owner, self.fencing_token, self.lease_seconds
                )
                if not result.get("valid"):
                    raise RuntimeError(result.get("error", "RUNNER_LEASE_HEARTBEAT_REJECTED"))
            except Exception as exc:
                self._error = exc
                self._stop.set()
                return

    def fencing_context(self):
        if not self._started or self.fencing_token is None:
            raise RuntimeError("Global runner lease is not held")
        self.check()
        return (self.owner, self.fencing_token)

    def check(self):
        if not self._started:
            raise RuntimeError("Global runner lease is not held")
        if self._error is not None:
            raise RuntimeError("Global runner lease heartbeat failed") from self._error
        result = self.storage.runner_lease_check(self.owner, self.fencing_token)
        if not result.get("valid"):
            raise RuntimeError("Global runner lease is no longer valid")
        return True

    def release(self):
        if not self._started:
            return {"success": True, "released": False}
        self._stop.set()
        if self._thread is not None:
            request_timeout = getattr(self.storage, "timeout", 45)
            # requests accepts (connect, read) timeout tuples; use the read
            # timeout when choosing how long to wait for the heartbeat thread.
            if isinstance(request_timeout, tuple):
                request_timeout = max(request_timeout)
            self._thread.join(timeout=float(request_timeout) + 5)
            if self._thread.is_alive():
                raise RuntimeError("Global runner lease heartbeat did not stop safely")

        heartbeat_error = self._error
        # Keep local state until the backend confirms release. If the request
        # fails or its outcome is ambiguous, callers can retry with the same
        # owner and fencing token.
        result = self.storage.runner_lease_release(self.owner, self.fencing_token)
        if not isinstance(result, dict) or result.get("success") is not True:
            raise RuntimeError("Global runner lease release was not confirmed")

        self._started = False
        self._thread = None
        self.fencing_token = None
        if heartbeat_error is not None:
            raise RuntimeError("Global runner lease heartbeat failed") from heartbeat_error
        return result

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False

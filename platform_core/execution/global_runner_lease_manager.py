import threading
import uuid


class GlobalRunnerLeaseManager:
    """Owns the single platform-wide runner lease for one execution batch."""

    def __init__(
        self,
        storage,
        lease_seconds=180,
        heartbeat_interval=60,
        owner=None,
    ):
        if storage is None:
            raise ValueError("Storage is required")
        for method in (
            "runner_lease_acquire",
            "runner_lease_heartbeat",
            "runner_lease_check",
            "runner_lease_release",
        ):
            if not callable(getattr(storage, method, None)):
                raise TypeError(f"Storage must implement {method}()")
        if lease_seconds < 30:
            raise ValueError("Lease duration must be at least 30 seconds")
        if heartbeat_interval <= 0 or heartbeat_interval >= lease_seconds:
            raise ValueError("Heartbeat interval must be positive and shorter than lease duration")

        self.storage = storage
        self.lease_seconds = lease_seconds
        self.heartbeat_interval = heartbeat_interval
        self.owner = owner or f"runner-{uuid.uuid4().hex}"
        self.fencing_token = None
        self._stop_event = threading.Event()
        self._thread = None
        self._error = None
        self._started = False

    def start(self):
        if self._started:
            raise RuntimeError("Global runner lease is already running")

        result = self.storage.runner_lease_acquire(
            owner=self.owner,
            lease_seconds=self.lease_seconds,
        )
        if result.get("acquired") is not True:
            raise RuntimeError("Global runner lease is already held")
        token = result.get("fencing_token")
        if type(token) is not int or token < 1:
            raise RuntimeError("Global runner lease returned an invalid fencing token")

        self.fencing_token = token
        try:
            set_context = getattr(self.storage, "set_monitoring_fencing_context", None)
            if callable(set_context):
                set_context(self.owner, token)

            self._error = None
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._heartbeat_loop,
                name=f"global-runner-heartbeat-{self.owner}",
                daemon=True,
            )
            self._thread.start()
            self._started = True
        except Exception:
            self._thread = None
            try:
                self.storage.runner_lease_release(self.owner, token)
            finally:
                self._clear_context()
            raise
        return result

    def _clear_context(self):
        clear_context = getattr(
            self.storage, "clear_monitoring_fencing_context", None
        )
        if callable(clear_context):
            clear_context()

    def _heartbeat_loop(self):
        while not self._stop_event.wait(self.heartbeat_interval):
            try:
                result = self.storage.runner_lease_heartbeat(
                    owner=self.owner,
                    fencing_token=self.fencing_token,
                    lease_seconds=self.lease_seconds,
                )
                if result.get("renewed") is False or result.get("valid") is False:
                    raise RuntimeError("Global runner lease heartbeat was rejected")
            except Exception as exc:
                self._error = exc
                self._stop_event.set()
                return

    def check(self):
        if not self._started:
            raise RuntimeError("Global runner lease is not running")
        if self._error is not None:
            raise RuntimeError(
                f"Global runner lease heartbeat failed: {self._error}"
            ) from self._error
        result = self.storage.runner_lease_check(
            owner=self.owner,
            fencing_token=self.fencing_token,
        )
        if result.get("valid") is not True:
            raise RuntimeError("Global runner lease is no longer valid")
        return True

    def stop(self):
        if not self._started:
            return
        self._stop_event.set()
        timeout = self.heartbeat_interval + getattr(self.storage, "timeout", 45) + 5
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            raise RuntimeError("Global runner heartbeat thread did not stop safely")
        self._started = False
        if self._error is not None:
            raise RuntimeError(
                f"Global runner lease heartbeat failed: {self._error}"
            ) from self._error

    def release(self):
        stop_error = None
        if self._started:
            try:
                self.stop()
            except Exception as exc:
                # The server-side release must still run if heartbeat shutdown fails.
                stop_error = exc

        try:
            if self.fencing_token is None:
                result = None
            else:
                result = self.storage.runner_lease_release(
                    owner=self.owner,
                    fencing_token=self.fencing_token,
                )
        finally:
            self._started = False
            self._clear_context()

        if stop_error is not None:
            raise stop_error
        return result

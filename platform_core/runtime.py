import os
import uuid

from platform_core.architecture_initializer import ArchitectureInitializer
from platform_core.storage.memory_storage import InMemoryStorage
from platform_core.persistence.checkpoint_manager import CheckpointManager
from platform_core.persistence.state_loader import StateLoader
from platform_core.monitoring.health_monitor import HealthMonitor
from platform_core.monitoring.system_reporter import SystemReporter
from platform_core.orchestrator import ExecutionOrchestrator

from platform_core.task_queue.task_lifecycle_manager import TaskLifecycleManager
from platform_core.task_queue.retry_controller import RetryController
from platform_core.task_queue.recovery_controller import RecoveryController

from platform_core.execution.execution_engine import ExecutionEngine
from platform_core.execution.lease_manager import ExecutionLeaseManager
from platform_core.execution.runner_lease_manager import RunnerLeaseManager
from platform_core.execution.runner_session_manager import RunnerSessionManager


class WorkerHealthProbe:

    def __init__(self, worker_manager, worker_id):
        self.worker_manager = worker_manager
        self.worker_id = worker_id

    def health_check(self):
        try:
            return self.worker_manager.health_check(
                self.worker_id
            )
        except Exception:
            return False


class ArchitectureRuntime:

    def __init__(self, storage=None, task_storage=None, lease_storage=None, persistent_task_manager=True):
        if storage is not None and task_storage is not None:
            raise ValueError("Use either storage or task_storage, not both")

        self.task_storage = (
            task_storage if task_storage is not None
            else storage if storage is not None
            else InMemoryStorage()
        )
        self.storage = self.task_storage  # Backward-compatible alias.
        self.persistent_task_manager = bool(persistent_task_manager)

        required_lease_methods = (
            "lease_start", "lease_heartbeat", "lease_check", "lease_release",
            "lease_inspect",
        )
        if lease_storage is None and all(
            callable(getattr(self.task_storage, name, None))
            for name in required_lease_methods
        ):
            # Local mode: InMemoryStorage provides both interfaces.
            self.lease_storage = self.task_storage
        else:
            # Production mode must inject the shared Apps Script lease adapter.
            self.lease_storage = lease_storage

        self.initialized = False
        self.runner_lease_manager = None
        self.session_manager = None
        self.runner_session = None

    @classmethod
    def from_environment(cls):
        """Build a runtime using shared Apps Script storage in GitHub Actions.

        Local development remains backward-compatible and uses InMemoryStorage.
        GitHub Actions defaults to production storage so a missing secret cannot
        silently turn a hosted run into an ephemeral in-memory run.
        """
        configured_mode = os.environ.get("UWP_STORAGE_MODE")
        if configured_mode:
            mode = configured_mode.strip().lower()
        else:
            mode = (
                "production"
                if os.environ.get("GITHUB_ACTIONS", "").lower() == "true"
                else "local"
            )

        if mode in {"local", "memory", "in_memory"}:
            return cls()

        if mode not in {"production", "apps_script"}:
            raise RuntimeError(
                "Invalid UWP_STORAGE_MODE. Use local or production."
            )

        url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
        token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
        if not url or not token:
            raise RuntimeError(
                "Production storage configuration is incomplete: "
                "GOOGLE_APPS_SCRIPT_URL and GOOGLE_APPS_SCRIPT_TOKEN are required."
            )

        from platform_core.storage.apps_script_storage import AppsScriptStorage

        try:
            shared_storage = AppsScriptStorage(url=url, token=token)
            if shared_storage.health_check() is not True:
                raise RuntimeError("Storage health check did not confirm CONNECTED")
        except Exception:
            # Do not propagate adapter exceptions that may contain secret URLs.
            raise RuntimeError(
                "Production Apps Script storage is unavailable or misconfigured."
            ) from None

        return cls(
            task_storage=shared_storage,
            lease_storage=shared_storage,
        )

    def _create_lease_manager(self):
        run_id = os.environ.get(
            "GITHUB_RUN_ID",
            "local",
        )

        run_attempt = os.environ.get(
            "GITHUB_RUN_ATTEMPT",
            "1",
        )

        owner = (
            f"runner-{run_id}-"
            f"attempt-{run_attempt}-"
            f"{uuid.uuid4().hex}"
        )

        if self.lease_storage is None:
            raise RuntimeError(
                "A lease_storage adapter is required; configure a shared "
                "AppsScriptStorage for production or InMemoryStorage locally"
            )

        return ExecutionLeaseManager(
            storage=self.lease_storage,
            lease_seconds=180,
            heartbeat_interval=60,
            owner=owner,
        )

    def initialize(self):
        if self.initialized:
            return self.components
        if (
            self.runner_lease_manager is not None
            and self.runner_lease_manager.fencing_token is not None
        ):
            raise RuntimeError(
                "Global runner lease cleanup is pending; confirm release before reinitializing"
            )
        required_lease_methods = (
            "lease_start", "lease_heartbeat", "lease_check", "lease_release",
            "lease_inspect",
        )
        missing_lease_methods = [
            name for name in required_lease_methods
            if not callable(getattr(self.lease_storage, name, None))
        ] if self.lease_storage is not None else list(required_lease_methods)
        if missing_lease_methods:
            raise RuntimeError(
                "Lease storage is missing required methods: "
                + ", ".join(missing_lease_methods)
            )

        run_id = os.environ.get("GITHUB_RUN_ID", "local")
        run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
        runner_owner = f"runner-{run_id}-attempt-{run_attempt}-{uuid.uuid4().hex}"
        self.runner_lease_manager = RunnerLeaseManager(
            storage=self.lease_storage,
            lease_seconds=180,
            heartbeat_interval=60,
            owner=runner_owner,
        )
        # Acquire the platform-wide lease before initializing workers or
        # allowing this process to begin platform work.
        self.runner_lease_manager.acquire()

        try:
            production_mode = (
                os.environ.get("UWP_STORAGE_MODE", "").strip().lower()
                in {"production", "apps_script"}
                or self.task_storage.__class__.__name__ == "AppsScriptStorage"
            )
            if production_mode and not callable(
                getattr(self.task_storage, "fenced_atomic_update", None)
            ):
                raise RuntimeError(
                    "Production task storage lacks server-enforced runner fencing"
                )
            fencing_context = self.runner_lease_manager.fencing_context()
            set_monitoring_fence = getattr(self.task_storage, "set_monitoring_fencing_context", None)
            if callable(set_monitoring_fence):
                set_monitoring_fence(*fencing_context)
            elif production_mode:
                raise RuntimeError(
                    "Production storage lacks fenced monitoring write support"
                )
            self.session_manager = RunnerSessionManager(
                storage=self.task_storage,
                fencing_context=(fencing_context if callable(getattr(self.task_storage, "fenced_atomic_update", None)) else None),
                max_runtime_seconds=int(os.environ.get("UWP_RUNNER_MAX_RUNTIME_SECONDS", "19800")),
                safety_margin_seconds=int(os.environ.get("UWP_RUNNER_HANDOFF_MARGIN_SECONDS", "300")),
            )
            # The shared global lease has already been acquired above.
            # That lease is the authority that permits takeover of a stale
            # RUNNING session after a crashed runner.
            self.runner_session = self.session_manager.start(
                run_id=f"{run_id}-attempt-{run_attempt}",
                owner=self.runner_lease_manager.owner,
                allow_takeover=True,
            )
            self.components = ArchitectureInitializer().initialize(
                task_storage=self.task_storage,
                fencing_context=(fencing_context if callable(getattr(self.task_storage, "fenced_atomic_update", None)) else None),
                persistent_task_manager=self.persistent_task_manager,
            )
        except Exception:
            if self.session_manager is not None and self.runner_session is not None:
                try:
                    self.session_manager.abort(
                        self.runner_lease_manager.owner,
                        reason="runtime_initialization_failed",
                    )
                finally:
                    self.runner_session = None
            self.runner_lease_manager.release()
            self.runner_lease_manager = None
            raise

        self.worker_registry = self.components[
            "worker_registry"
        ]

        self.worker_manager = self.components[
            "worker_manager"
        ]

        self.task_manager = self.components[
            "task_manager"
        ]
        # Task manager receives fencing context during construction, before its
        # initial state write, so even initialization is protected.

        self.event_bus = self.components[
            "event_bus"
        ]

        fencing_context = self.runner_lease_manager.fencing_context()
        self.checkpoints = CheckpointManager(
            self.task_storage,
            namespace="architecture",
            fencing_context=(fencing_context if callable(getattr(self.task_storage, "fenced_atomic_update", None)) else None),
        )

        self.state_loader = StateLoader(
            self.checkpoints
        )

        self.health_monitor = HealthMonitor()
        self.reporter = SystemReporter()

        self.lifecycle_manager = TaskLifecycleManager(
            self.task_manager
        )

        self.retry_controller = RetryController(
            self.task_manager
        )

        self.recovery_controller = RecoveryController(
            task_manager=self.task_manager,
            lifecycle_manager=self.lifecycle_manager,
            retry_controller=self.retry_controller,
            lease_storage=self.lease_storage,
        )

        self.execution_engine = ExecutionEngine(
            task_manager=self.task_manager,
            lifecycle_manager=self.lifecycle_manager,
            retry_controller=self.retry_controller,
            worker_manager=self.worker_manager,
            lease_manager_factory=self._create_lease_manager,
        )

        self.orchestrator = ExecutionOrchestrator(
            self.worker_manager,
            self.task_manager,
            self.checkpoints,
            execution_engine=self.execution_engine,
        )

        self.previous_state = self.state_loader.restore(
            "runtime"
        )

        self.metrics = (
            self.previous_state.get("metrics", {})
            if self.previous_state
            else {
                "tasks_completed": 0,
                "tasks_failed": 0
            }
        )

        self.initialized = True

        return self.components

    def register_worker(self, worker_id, worker, context=None):
        self._require_initialized()
        self._require_runner_lease()

        result = self.orchestrator.register_worker(
            worker_id,
            worker,
            context
        )

        probe = WorkerHealthProbe(
            self.worker_manager,
            worker_id
        )

        self.health_monitor.register(
            f"worker:{worker_id}",
            probe
        )

        return result

    def submit_task(self, worker_id, payload=None, priority=5):
        self._require_initialized()
        self._require_runner_lease()

        return self.orchestrator.create_task(
            worker_id,
            payload,
            priority
        )

    def execute_task(self, task_id):
        self._require_initialized()
        self._require_runner_lease()

        result = self.execution_engine.execute_task(
            task_id
        )

        if result["status"] == "SUCCESS":
            self.metrics["tasks_completed"] += 1
        elif result["status"] in {"FAILED", "RETRY", "DEAD_LETTER"}:
            self.metrics["tasks_failed"] += 1

        self.save_state()

        return result

    def run_once(self, max_tasks=100):
        self._require_initialized()
        self._require_runner_lease()

        if self.session_manager.should_handoff(self.runner_lease_manager.owner):
            return {
                "recovery_results": [],
                "execution_results": [],
                "handoff_required": True,
            }

        recovery_results = (
            self.recovery_controller.recover_stale_tasks()
        )

        execution_results = self.execution_engine.run_once(
            max_tasks=max_tasks
        )
        self.session_manager.checkpoint(
            self.runner_lease_manager.owner,
            {
                "completed_tasks": self.metrics["tasks_completed"],
                "failed_tasks": self.metrics["tasks_failed"],
                "last_run_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
            },
        )

        return {
            "recovery_results": recovery_results,
            "execution_results": execution_results,
            "handoff_required": self.session_manager.should_handoff(
                self.runner_lease_manager.owner
            ),
        }

    def save_state(self):
        self._require_initialized()
        self._require_runner_lease()

        state = {
            "metrics": self.metrics,
            "worker_ids": list(
                self.worker_manager.workers.keys()
            ),
        }

        return self.checkpoints.save(
            "runtime",
            state
        )

    def health_report(self):
        self._require_initialized()

        results = self.health_monitor.check_all()

        return self.reporter.generate(results)

    def shutdown(self):
        """Persist session state, stop workers, then release the global lease.

        Cleanup is best-effort across every stage: a checkpoint/session error
        must not prevent worker shutdown or the final lease-release attempt.
        The first error is re-raised after all cleanup actions have been tried.
        """
        first_error = None

        def remember_error(exc):
            nonlocal first_error
            if first_error is None:
                first_error = exc

        try:
            if self.initialized:
                try:
                    self.save_state()
                except Exception as exc:
                    remember_error(exc)

            # Worker cleanup is deliberately independent of initialized.
            # If shutdown previously failed, a later shutdown() call must be
            # able to retry resource cleanup even after the global lease was
            # released. No shared-state writes happen in this retry path.
            worker_manager = getattr(self, "worker_manager", None)
            if worker_manager is not None:
                for worker_id in list(worker_manager.workers.keys()):
                    if worker_manager.status.get(worker_id) in {"READY", "ERROR"}:
                        try:
                            worker_manager.stop(worker_id)
                        except Exception as exc:
                            remember_error(exc)

            if self.initialized:
                # Only finalize after checkpoint persistence and all worker
                # shutdowns have been confirmed.
                if (
                    first_error is None
                    and self.session_manager is not None
                    and self.runner_session is not None
                ):
                    try:
                        pending = bool(
                            self.task_manager.list_tasks(status="PENDING")
                            or self.task_manager.list_tasks(status="RETRY")
                            or self.task_manager.list_tasks(status="RUNNING")
                        )
                        self.session_manager.finish(
                            self.runner_lease_manager.owner,
                            queue_pending=pending,
                        )
                        self.runner_session = None
                    except Exception as exc:
                        remember_error(exc)
        finally:
            self.initialized = False
            if self.runner_lease_manager is not None:
                manager = self.runner_lease_manager
                try:
                    manager.release()
                except Exception as exc:
                    remember_error(exc)
                else:
                    # Keep the manager attached if release is unconfirmed so
                    # callers can retry cleanup with its fencing token intact.
                    self.runner_lease_manager = None

        if first_error is not None:
            raise first_error

    def _require_initialized(self):
        if not self.initialized:
            raise RuntimeError(
                "Architecture Runtime is not initialized"
            )

    def _require_runner_lease(self):
        if self.runner_lease_manager is None:
            raise RuntimeError("Global runner lease is not held")
        self.runner_lease_manager.check()

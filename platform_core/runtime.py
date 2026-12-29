import os
import uuid
import json
import importlib.util
import sys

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
from platform_core.execution.global_runner_lease_manager import GlobalRunnerLeaseManager
from platform_core.monitoring.public_source_scheduler import PublicSourceScheduler
from platform_core.monitoring.public_source_task_dispatcher import PublicSourceTaskDispatcher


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

    def __init__(self, storage=None):
        self.storage = storage or InMemoryStorage()
        self.initialized = False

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

        return ExecutionLeaseManager(
            storage=self.storage,
            lease_seconds=180,
            heartbeat_interval=60,
            owner=owner,
        )

    def _supports_global_runner_lease(self):
        required = (
            "runner_lease_acquire",
            "runner_lease_heartbeat",
            "runner_lease_check",
            "runner_lease_release",
        )
        return all(callable(getattr(self.storage, name, None)) for name in required)

    def _create_global_runner_lease_manager(self):
        if not self._supports_global_runner_lease():
            raise RuntimeError("Storage does not support global runner leases")

        run_id = os.environ.get("GITHUB_RUN_ID", "local")
        run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
        owner = f"runner-{run_id}-attempt-{run_attempt}-{uuid.uuid4().hex}"
        return GlobalRunnerLeaseManager(
            storage=self.storage,
            lease_seconds=180,
            heartbeat_interval=60,
            owner=owner,
        )

    def _load_public_source_workers(self, config):
        if not isinstance(config, dict) or config.get("enabled") is not True:
            return []

        loaded = []
        for source in config.get("sources", []):
            if source.get("enabled") is not True:
                continue
            worker_id = source.get("worker_id")
            manifest = self.worker_registry.get(worker_id)
            if not isinstance(manifest, dict):
                raise RuntimeError(f"Worker manifest not found: {worker_id}")
            entry_point = str(manifest.get("entry_point") or "")
            if ":" not in entry_point:
                raise RuntimeError(f"Invalid worker entry_point for {worker_id}")
            module_name, class_name = entry_point.split(":", 1)
            manifest_path = manifest.get("_manifest_path")
            if not manifest_path:
                raise RuntimeError(f"Worker manifest path missing: {worker_id}")
            module_path = os.path.join(
                os.path.dirname(manifest_path),
                module_name.replace(".", os.sep) + ".py",
            )
            if not os.path.isfile(module_path):
                raise RuntimeError(f"Worker module not found: {module_path}")
            unique_name = f"uwp_public_source_{worker_id}"
            spec = importlib.util.spec_from_file_location(unique_name, module_path)
            if spec is None or spec.loader is None:
                raise RuntimeError(f"Cannot load worker module: {worker_id}")
            module = importlib.util.module_from_spec(spec)
            sys.modules[unique_name] = module
            spec.loader.exec_module(module)
            worker_class = getattr(module, class_name, None)
            if worker_class is None:
                raise RuntimeError(f"Worker class not found: {entry_point}")
            worker = worker_class()
            self.worker_manager.register(worker_id, worker)
            self.worker_manager.start(worker_id, context={"storage": self.storage})
            if not self.worker_manager.health_check(worker_id):
                raise RuntimeError(f"Worker failed health check: {worker_id}")
            self.health_monitor.register(
                f"worker:{worker_id}",
                WorkerHealthProbe(self.worker_manager, worker_id),
            )
            loaded.append(worker_id)
        return loaded

    def _finalize_public_source_tasks(self):
        if not getattr(self, "public_source_scheduler", None):
            return []
        finalized = []
        for source_id, source in self.public_source_scheduler.sources.items():
            state = self.public_source_scheduler.get_state(source_id)
            task_id = state.get("pending_task_id")
            if not task_id:
                continue
            task = self.task_manager.get_task(task_id)
            if task is None or task.get("status") not in {"SUCCESS", "FAILED", "DEAD_LETTER"}:
                continue

            result = {}
            history = task.get("history") or []
            if task.get("status") == "SUCCESS" and history:
                details = history[-1].get("details") or {}
                candidate = details.get("result")
                if isinstance(candidate, dict):
                    result = candidate
            if task.get("status") != "SUCCESS":
                result = {
                    "poll_status": "FAILED",
                    "backoff_seconds": source.get("target_interval_seconds", 60),
                    "request_count": 0,
                }
            self.public_source_scheduler.record_poll_result(source_id, result)
            self.public_source_scheduler.clear_dispatch(source_id, task_id)
            finalized.append({
                "source_id": source_id,
                "task_id": task_id,
                "status": task.get("status"),
            })
        return finalized

    def initialize(self):
        if self.initialized:
            return self.components

        self.components = ArchitectureInitializer().initialize(
            task_storage=self.storage
        )

        self.worker_registry = self.components[
            "worker_registry"
        ]

        self.worker_manager = self.components[
            "worker_manager"
        ]

        self.task_manager = self.components[
            "task_manager"
        ]

        self.event_bus = self.components[
            "event_bus"
        ]

        self.checkpoints = CheckpointManager(
            self.storage,
            namespace="architecture",
        )

        self.state_loader = StateLoader(
            self.checkpoints
        )

        self.health_monitor = HealthMonitor()
        self.reporter = SystemReporter()

        config_path = os.path.join("config", "public_sources.json")
        self.public_source_config = None
        self.public_source_workers = []
        self.public_source_scheduler = None
        self.public_source_dispatcher = None
        if os.path.isfile(config_path):
            with open(config_path, "r", encoding="utf-8") as config_file:
                self.public_source_config = json.load(config_file)
            source_storage_ready = (
                self._supports_global_runner_lease()
                and callable(getattr(self.storage, "set_monitoring_fencing_context", None))
                and callable(getattr(self.storage, "clear_monitoring_fencing_context", None))
                and callable(getattr(self.storage, "fenced_atomic_update_current", None))
                and callable(getattr(self.storage, "monitor_upsert", None))
                and callable(getattr(self.storage, "monitor_analysis_upsert", None))
            )
            if self.public_source_config.get("enabled") is True and source_storage_ready:
                self.public_source_workers = self._load_public_source_workers(
                    self.public_source_config
                )
                self.public_source_scheduler = PublicSourceScheduler(
                    self.storage, self.public_source_config
                )
                self.public_source_dispatcher = PublicSourceTaskDispatcher(
                    self.public_source_scheduler, self.task_manager
                )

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
        )

        self.execution_engine = ExecutionEngine(
            task_manager=self.task_manager,
            lifecycle_manager=self.lifecycle_manager,
            retry_controller=self.retry_controller,
            worker_manager=self.worker_manager,
            lease_manager_factory=self._create_lease_manager,
            global_runner_lease_factory=(
                self._create_global_runner_lease_manager
                if self._supports_global_runner_lease()
                else None
            ),
        )

        self.orchestrator = ExecutionOrchestrator(
            self.worker_manager,
            self.task_manager,
            self.checkpoints,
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

        return self.orchestrator.create_task(
            worker_id,
            payload,
            priority
        )

    def execute_task(self, task_id):
        self._require_initialized()

        result = self.execution_engine.execute_task(
            task_id
        )

        if result["status"] == "SUCCESS":
            self.metrics["tasks_completed"] += 1
        else:
            self.metrics["tasks_failed"] += 1

        self.save_state()

        return result

    def run_once(self, max_tasks=100):
        self._require_initialized()

        with self.execution_engine._global_runner_scope():
            recovery_results = (
                self.recovery_controller.recover_stale_tasks()
            )
            reconciliation_results = []
            dispatch_results = []
            if getattr(self, "public_source_dispatcher", None) is not None:
                reconciliation_results = (
                    self.public_source_dispatcher.reconcile_pending()
                )
                dispatch_results = self.public_source_dispatcher.dispatch_due(
                    max_sources=min(max_tasks, 7)
                )

            execution_results = self.execution_engine.run_once(
                max_tasks=max_tasks
            )
            completed_source_results = self._finalize_public_source_tasks()
            if getattr(self, "public_source_dispatcher", None) is not None:
                reconciliation_results.extend(
                    self.public_source_dispatcher.reconcile_pending()
                )

        result = {
            "recovery_results": recovery_results,
            "execution_results": execution_results,
        }
        if getattr(self, "public_source_dispatcher", None) is not None:
            result.update({
                "source_reconciliation_results": reconciliation_results,
                "source_dispatch_results": dispatch_results,
                "completed_source_results": completed_source_results,
            })
        return result

    def save_state(self):
        self._require_initialized()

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
        if not self.initialized:
            return

        self.save_state()

        for worker_id in list(
            self.worker_manager.workers.keys()
        ):
            if self.worker_manager.status.get(
                worker_id
            ) == "READY":
                self.worker_manager.stop(worker_id)

        self.initialized = False

    def _require_initialized(self):
        if not self.initialized:
            raise RuntimeError(
                "Architecture Runtime is not initialized"
            )

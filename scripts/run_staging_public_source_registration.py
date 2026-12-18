"""Read-only staging registration check for the currently approved public-source workers.

This verifies dependencies, configuration, worker initialization, and health
against staging storage. It deliberately does not execute collection tasks or
write monitoring records.
"""
import json
import os
import sys
from types import SimpleNamespace

from platform_core.monitoring.health_monitor import HealthMonitor
from platform_core.plugin_system.auto_registrar import AutomaticRegistrar
from platform_core.plugin_system.worker_manager import WorkerManager
from platform_core.storage.apps_script_storage import AppsScriptStorage


REQUIRED_WORKERS = ("hackernews_collector",)


def validate_registration(registration, required_workers=REQUIRED_WORKERS):
    workers = registration.get("workers") or {}
    missing = sorted(set(required_workers) - set(workers))
    errors = registration.get("errors") or []
    if missing or errors:
        details = ", ".join(missing) if missing else "none"
        error_ids = ", ".join(
            f"{item.get('id', 'unknown')}:{item.get('error', 'registration failed')}"
            for item in errors
        ) or "none"
        raise RuntimeError(
            "Staging worker registration failed closed; "
            f"missing={details}; errors={error_ids}"
        )

    not_ready = sorted(
        worker_id for worker_id in required_workers
        if workers[worker_id].get("status") != "READY"
    )
    if not_ready:
        raise RuntimeError(
            "Staging workers are not READY: " + ", ".join(not_ready)
        )
    return {worker_id: workers[worker_id]["status"] for worker_id in required_workers}


def main():
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Staging Apps Script configuration is missing")

    storage = AppsScriptStorage(url=url, token=token)
    registrar = None
    try:
        if storage.health_check() is not True:
            raise RuntimeError("Staging Apps Script health check failed")

        # Minimal registrar host: no runner session, global lease, task queue,
        # collection task, or monitoring write is created by this check.
        runtime = SimpleNamespace(
            initialized=True,
            worker_manager=WorkerManager(),
            health_monitor=HealthMonitor(),
        )
        registrar = AutomaticRegistrar(runtime)
        approvals = registrar.approvals.get("approved_worker_ids", [])
        if set(REQUIRED_WORKERS) - set(approvals):
            raise RuntimeError("The currently implemented public-source worker must be explicitly approved")

        registration = registrar.register_all({"storage": storage})
        ready = validate_registration(registration)

        health = runtime.health_monitor.check_all()
        unhealthy = [item["name"] for item in health if item["status"] != "HEALTHY"]
        if unhealthy:
            raise RuntimeError("Staging worker health check failed: " + ", ".join(unhealthy))

        print(json.dumps({
            "event": "staging_public_source_registration_passed",
            "workers": ready,
            "health": "HEALTHY",
            "collection_executed": False,
            "monitoring_records_written": False,
        }, sort_keys=True))
    finally:
        if registrar is not None:
            registrar.shutdown()
        storage.session.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(json.dumps({
            "event": "staging_public_source_registration_failed",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, sort_keys=True))
        sys.exit(1)

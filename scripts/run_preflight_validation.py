"""Read-only preflight for production storage and explicitly approved workers.

This check validates configuration and dependency availability without loading,
starting, or executing workers and without reading or mutating task records.
"""
import importlib.metadata
import json
import os
import re
from pathlib import Path

from platform_core.storage.apps_script_storage import AppsScriptStorage


APPROVAL_FILE = Path("config/registration-approvals.json")
WORKER_ROOT = Path("plugins/workers")
WORKER_API_VERSION = "1.0"


def _load_approved_workers(approval_file=APPROVAL_FILE):
    data = json.loads(Path(approval_file).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Registration approvals must be a JSON object")
    approved = data.get("approved_worker_ids", [])
    if not isinstance(approved, list) or any(
        not isinstance(item, str) or not item.strip() for item in approved
    ):
        raise ValueError("approved_worker_ids must be a list of non-empty strings")
    if len(approved) != len(set(approved)):
        raise ValueError("approved_worker_ids contains duplicates")
    return approved


def _validate_worker(worker_id, worker_root=WORKER_ROOT):
    if (
        not isinstance(worker_id, str)
        or worker_id in {".", ".."}
        or not re.fullmatch(r"[a-zA-Z0-9_.-]+", worker_id)
    ):
        raise ValueError(f"Invalid approved worker ID: {worker_id!r}")

    root = Path(worker_root).resolve()
    worker_dir = (root / worker_id).resolve()
    if worker_dir == root or not worker_dir.is_relative_to(root):
        raise ValueError(f"Worker path escapes approved worker directory: {worker_id}")

    manifest_path = worker_dir / "worker.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Worker manifest missing: {worker_id}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    required = ("id", "name", "version", "api_version", "entry_point", "enabled", "dependencies")
    missing = [key for key in required if key not in manifest]
    if missing:
        raise ValueError(f"Worker {worker_id} manifest missing fields: {', '.join(missing)}")
    if manifest["id"] != worker_id:
        raise ValueError(f"Worker manifest ID mismatch: {worker_id}")
    if manifest["api_version"] != WORKER_API_VERSION:
        raise ValueError(f"Worker API version unsupported: {worker_id}")
    if manifest["enabled"] is not True:
        raise ValueError(f"Approved worker is not enabled: {worker_id}")
    if not isinstance(manifest["dependencies"], list):
        raise ValueError(f"Worker dependencies must be a list: {worker_id}")

    entry_point = manifest["entry_point"]
    if not isinstance(entry_point, str) or ":" not in entry_point:
        raise ValueError(f"Invalid worker entry point: {worker_id}")
    module_name, class_name = entry_point.split(":", 1)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", module_name):
        raise ValueError(f"Invalid worker module path: {worker_id}")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", class_name):
        raise ValueError(f"Invalid worker class name: {worker_id}")

    module_path = (worker_dir / (module_name.replace(".", "/") + ".py")).resolve()
    if not module_path.is_relative_to(worker_dir) or not module_path.is_file():
        raise FileNotFoundError(f"Worker entry-point file missing or unsafe: {worker_id}")

    for dependency in manifest["dependencies"]:
        if not isinstance(dependency, str) or not dependency.strip():
            raise ValueError(f"Invalid dependency declaration: {worker_id}")
        package = re.split(r"[<>=!~;\[]", dependency, 1)[0].strip()
        if not package:
            raise ValueError(f"Invalid dependency declaration: {worker_id}")
        try:
            importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError as exc:
            raise RuntimeError(
                f"Worker dependency is not installed: {worker_id}:{package}"
            ) from exc

    return {"worker_id": worker_id, "status": "VALID", "dependencies_checked": len(manifest["dependencies"])}


def run_preflight(storage=None, approval_file=APPROVAL_FILE, worker_root=WORKER_ROOT):
    """Check storage ping and approved worker files; never acquires leases or writes."""
    url = os.environ.get("GOOGLE_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("GOOGLE_APPS_SCRIPT_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Production storage configuration requires both Apps Script secrets")

    storage = storage if storage is not None else AppsScriptStorage(url=url, token=token)
    if storage.health_check() is not True:
        raise RuntimeError("Production storage health check did not confirm CONNECTED")

    approved = _load_approved_workers(approval_file)
    worker_results = [
        _validate_worker(worker_id, worker_root=worker_root)
        for worker_id in approved
    ]
    report = {
        "status": "passed",
        "storage_health": "CONNECTED",
        "approved_worker_count": len(worker_results),
        "workers": worker_results,
        "read_only": True,
        "workers_started": False,
        "tasks_read": False,
        "mutations_performed": False,
        "successor_requested": False,
    }
    print(
        "preflight_validation_passed "
        f"storage_health=CONNECTED approved_workers={len(worker_results)} "
        "read_only=true workers_started=false tasks_read=false "
        "mutations_performed=false successor_requested=false"
    )
    return report


if __name__ == "__main__":
    run_preflight()

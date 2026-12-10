import json

import pytest

from scripts import run_preflight_validation as preflight


class HealthyStorage:
    def __init__(self):
        self.health_calls = 0

    def health_check(self):
        self.health_calls += 1
        return True


def _make_worker(tmp_path, dependencies=None):
    root = tmp_path / "workers"
    worker = root / "demo_worker"
    worker.mkdir(parents=True)
    (worker / "worker.py").write_text("class DemoWorker: pass\n", encoding="utf-8")
    manifest = {
        "id": "demo_worker",
        "name": "Demo Worker",
        "version": "1.0.0",
        "api_version": "1.0",
        "entry_point": "worker:DemoWorker",
        "enabled": True,
        "dependencies": dependencies or [],
    }
    (worker / "worker.json").write_text(json.dumps(manifest), encoding="utf-8")
    approvals = tmp_path / "approvals.json"
    approvals.write_text(
        json.dumps({"approved_plugin_ids": [], "approved_worker_ids": ["demo_worker"]}),
        encoding="utf-8",
    )
    return approvals, root


def test_preflight_is_read_only_and_checks_approved_worker(tmp_path, monkeypatch):
    approvals, root = _make_worker(tmp_path, dependencies=["requests"])
    storage = HealthyStorage()
    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_URL", "https://script.google.com/macros/s/fake/exec")
    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_TOKEN", "not-logged-token")

    report = preflight.run_preflight(
        storage=storage,
        approval_file=approvals,
        worker_root=root,
    )

    assert storage.health_calls == 1
    assert report["status"] == "passed"
    assert report["approved_worker_count"] == 1
    assert report["workers"][0]["worker_id"] == "demo_worker"
    assert report["read_only"] is True
    assert report["workers_started"] is False
    assert report["tasks_read"] is False
    assert report["mutations_performed"] is False
    assert report["successor_requested"] is False


def test_preflight_rejects_missing_storage_secrets(monkeypatch):
    monkeypatch.delenv("GOOGLE_APPS_SCRIPT_URL", raising=False)
    monkeypatch.delenv("GOOGLE_APPS_SCRIPT_TOKEN", raising=False)

    with pytest.raises(RuntimeError, match="requires both Apps Script secrets"):
        preflight.run_preflight(storage=HealthyStorage())


def test_preflight_fails_closed_when_storage_is_unhealthy(tmp_path, monkeypatch):
    approvals, root = _make_worker(tmp_path)

    class UnhealthyStorage:
        def health_check(self):
            return False

    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_URL", "https://script.google.com/macros/s/fake/exec")
    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_TOKEN", "not-logged-token")

    with pytest.raises(RuntimeError, match="did not confirm CONNECTED"):
        preflight.run_preflight(
            storage=UnhealthyStorage(),
            approval_file=approvals,
            worker_root=root,
        )


def test_preflight_rejects_unapproved_worker_path_escape(tmp_path, monkeypatch):
    approvals = tmp_path / "approvals.json"
    approvals.write_text(
        json.dumps({"approved_worker_ids": ["../outside"]}),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_URL", "https://script.google.com/macros/s/fake/exec")
    monkeypatch.setenv("GOOGLE_APPS_SCRIPT_TOKEN", "not-logged-token")

    with pytest.raises(ValueError, match="Invalid approved worker ID"):
        preflight.run_preflight(
            storage=HealthyStorage(),
            approval_file=approvals,
            worker_root=tmp_path / "workers",
        )


@pytest.mark.parametrize("worker_id", [".", ".."])
def test_worker_validation_rejects_dot_path_ids(tmp_path, worker_id):
    root = tmp_path / "workers"
    root.mkdir()

    with pytest.raises(ValueError, match="Invalid approved worker ID"):
        preflight._validate_worker(worker_id, worker_root=root)


def test_worker_validation_rejects_symlink_escape(tmp_path):
    root = tmp_path / "workers"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "worker.json").write_text("{}", encoding="utf-8")
    link = root / "linked_worker"

    try:
        link.symlink_to(outside, target_is_directory=True)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"Symlinks are unavailable on this platform: {exc}")

    with pytest.raises(ValueError, match="escapes approved worker directory"):
        preflight._validate_worker("linked_worker", worker_root=root)

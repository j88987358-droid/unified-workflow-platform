from datetime import datetime, timezone

from platform_core.task_queue.recovery_controller import RecoveryController


class FakeStorage:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value):
        self.data[key] = value


class FakeTaskManager:
    def __init__(self, tasks):
        self.tasks = {
            task["task_id"]: task
            for task in tasks
        }
        self.storage = FakeStorage()

    def get_task(self, task_id):
        return self.tasks.get(task_id)

    def list_tasks(self, status=None):
        tasks = list(self.tasks.values())

        if status is not None:
            tasks = [
                task for task in tasks
                if task["status"] == status
            ]

        return tasks


class FakeLifecycleManager:
    def __init__(self, task_manager):
        self.task_manager = task_manager
        self.failed_tasks = []

    def mark_failed(self, task_id, details=None):
        self.failed_tasks.append(task_id)

        task = self.task_manager.get_task(task_id)
        task["status"] = "FAILED"

        return task


class FakeRetryController:
    def __init__(self):
        self.handled_tasks = []

    def handle_failure(self, task_id, error=None):
        self.handled_tasks.append(task_id)

        return {
            "task_id": task_id,
            "handled": True,
        }


def make_controller(task):
    now = datetime(
        2026, 11, 26, 12, 0, 0,
        tzinfo=timezone.utc
    )

    task_manager = FakeTaskManager([task])
    lifecycle = FakeLifecycleManager(task_manager)
    retry = FakeRetryController()

    controller = RecoveryController(
        task_manager=task_manager,
        lifecycle_manager=lifecycle,
        retry_controller=retry,
        stale_after_seconds=900,
        clock=lambda: now,
    )

    return (
        controller,
        task_manager,
        lifecycle,
        retry,
        now,
    )


def make_stale_task(**extra):
    task = {
        "task_id": "task-001",
        "status": "RUNNING",
        "started_at": "2026-11-26T11:30:00+00:00",
        "updated_at": "2026-11-26T11:30:00+00:00",
    }

    task.update(extra)

    return task


# TEST 1:
# Active and unexpired lease must not be considered stale.

def test_active_unexpired_lease_is_not_stale():
    task = make_stale_task(
        lease_status="ACTIVE",
        lease_owner="runner-1",
        lease_expires_at="2026-11-26T12:05:00+00:00",
    )

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is False


# TEST 2:
# Expired lease should allow stale task recovery.

def test_expired_lease_allows_stale_recovery():
    task = make_stale_task(
        lease_status="ACTIVE",
        lease_owner="runner-1",
        lease_expires_at="2026-11-26T11:55:00+00:00",
    )

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is True


# TEST 3:
# Active lease without expiry must be protected.

def test_active_lease_without_expiry_is_protected():
    task = make_stale_task(
        lease_status="ACTIVE",
        lease_owner="runner-1",
    )

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is False


# TEST 4:
# Invalid lease expiry must fail safely.

def test_active_lease_with_invalid_expiry_is_protected():
    task = make_stale_task(
        lease_status="ACTIVE",
        lease_owner="runner-1",
        lease_expires_at="INVALID_DATE",
    )

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is False


# TEST 5:
# Released lease must not block recovery.

def test_released_lease_does_not_block_recovery():
    task = make_stale_task(
        lease_status="RELEASED",
    )

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is True


# TEST 6:
# Task without lease metadata should use normal stale detection.

def test_task_without_lease_can_be_recovered():
    task = make_stale_task()

    controller, *_ = make_controller(task)

    assert controller.is_stale(task) is True


# TEST 7:
# Active lease must prevent recover_task from failing the task.

def test_active_lease_prevents_recover_task():
    task = make_stale_task(
        lease_status="ACTIVE",
        lease_owner="runner-1",
        lease_expires_at="2026-11-26T12:05:00+00:00",
    )

    (
        controller,
        task_manager,
        lifecycle,
        retry,
        _,
    ) = make_controller(task)

    result = controller.recover_task("task-001")

    assert result is None

    assert (
        task_manager.get_task("task-001")["status"]
        == "RUNNING"
    )

    assert lifecycle.failed_tasks == []
    assert retry.handled_tasks == []


class FakeDistributedLeaseStorage:
    def __init__(self, start_result=None, start_error=None, on_start=None):
        self.start_result = start_result or {
            "success": True,
            "valid": True,
        }
        self.start_error = start_error
        self.on_start = on_start
        self.start_calls = []
        self.release_calls = []

    def lease_inspect(self, task_id):
        return {"success": True, "active": False}

    def lease_start(self, task_id, owner, lease_seconds=180):
        self.start_calls.append({
            "task_id": task_id,
            "owner": owner,
            "lease_seconds": lease_seconds,
        })
        if self.start_error:
            raise self.start_error
        if self.on_start:
            self.on_start()
        if self.start_result.get("success") is not True:
            raise RuntimeError(self.start_result.get("error", "LEASE_START_FAILED"))
        return self.start_result

    def lease_release(self, task_id, owner, lease_seconds=180):
        self.release_calls.append({
            "task_id": task_id,
            "owner": owner,
            "lease_seconds": lease_seconds,
        })
        return {"success": True, "released": True}


class SuccessfulRetryController:
    def __init__(self):
        self.handled_tasks = []

    def handle_failure(self, task_id, error=None):
        self.handled_tasks.append(task_id)
        return {
            "task_id": task_id,
            "status": "RETRY",
            "retry_count": 1,
        }


def make_controller_with_lease(task, lease_storage):
    now = datetime(
        2026, 11, 26, 12, 0, 0,
        tzinfo=timezone.utc
    )
    task_manager = FakeTaskManager([task])
    lifecycle = FakeLifecycleManager(task_manager)
    retry = SuccessfulRetryController()
    controller = RecoveryController(
        task_manager=task_manager,
        lifecycle_manager=lifecycle,
        retry_controller=retry,
        stale_after_seconds=900,
        clock=lambda: now,
        lease_storage=lease_storage,
    )
    return controller, task_manager, lifecycle, retry


def test_recovery_lease_acquisition_failure_does_not_mutate_task():
    task = make_stale_task()
    lease = FakeDistributedLeaseStorage(
        start_result={"success": False, "error": "LEASE_ALREADY_HELD"}
    )
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    result = controller.recover_task("task-001")

    assert result is None
    assert task_manager.get_task("task-001")["status"] == "RUNNING"
    assert lifecycle.failed_tasks == []
    assert retry.handled_tasks == []
    assert lease.release_calls == []


def test_recovery_lease_backend_exception_fails_closed():
    task = make_stale_task()
    lease = FakeDistributedLeaseStorage(
        start_error=RuntimeError("temporary backend failure")
    )
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    result = controller.recover_task("task-001")

    assert result is None
    assert task_manager.get_task("task-001")["status"] == "RUNNING"
    assert lifecycle.failed_tasks == []
    assert retry.handled_tasks == []
    assert lease.release_calls == []


def test_recovery_refetches_task_after_acquiring_lease():
    task = make_stale_task()

    def complete_task_before_refetch():
        task["status"] = "COMPLETED"

    lease = FakeDistributedLeaseStorage(on_start=complete_task_before_refetch)
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    result = controller.recover_task("task-001")

    assert result is None
    assert task_manager.get_task("task-001")["status"] == "COMPLETED"
    assert lifecycle.failed_tasks == []
    assert retry.handled_tasks == []
    assert len(lease.release_calls) == 1


def test_successful_recovery_releases_only_its_acquired_lease():
    task = make_stale_task()
    lease = FakeDistributedLeaseStorage()
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    result = controller.recover_task("task-001")

    assert result["status"] == "RETRY"
    assert task_manager.get_task("task-001")["status"] == "FAILED"
    assert lifecycle.failed_tasks == ["task-001"]
    assert retry.handled_tasks == ["task-001"]
    assert len(lease.start_calls) == 1
    assert len(lease.release_calls) == 1
    assert lease.release_calls[0]["task_id"] == "task-001"
    assert lease.release_calls[0]["owner"] == lease.start_calls[0]["owner"]
    assert lease.release_calls[0]["lease_seconds"] == 60


def test_lease_inspection_backend_error_fails_closed_for_stale_scan():
    task = make_stale_task()

    class BrokenInspectLeaseStorage(FakeDistributedLeaseStorage):
        def lease_inspect(self, task_id):
            raise RuntimeError("inspection unavailable")

    lease = BrokenInspectLeaseStorage()
    controller, *_ = make_controller_with_lease(task, lease)

    assert controller.is_stale(task) is False
    assert controller.find_stale_tasks() == []


def test_recovery_fails_closed_when_lease_release_is_not_confirmed():
    task = make_stale_task()

    class UnconfirmedReleaseStorage(FakeDistributedLeaseStorage):
        def lease_release(self, task_id, owner, lease_seconds=180):
            self.release_calls.append({
                "task_id": task_id,
                "owner": owner,
                "lease_seconds": lease_seconds,
            })
            return {"success": True, "released": False}

    lease = UnconfirmedReleaseStorage()
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    import pytest
    with pytest.raises(RuntimeError, match="release was not confirmed"):
        controller.recover_task("task-001")

    # Recovery may have safely transitioned the task, but the caller must not
    # treat the operation as cleanly completed while its lease is unconfirmed.
    assert task_manager.get_task("task-001")["status"] == "FAILED"
    assert lifecycle.failed_tasks == ["task-001"]
    assert retry.handled_tasks == ["task-001"]
    assert len(lease.release_calls) == 1


def test_recovery_surfaces_lease_release_backend_exception():
    task = make_stale_task()

    class ReleaseExceptionStorage(FakeDistributedLeaseStorage):
        def lease_release(self, task_id, owner, lease_seconds=180):
            self.release_calls.append({
                "task_id": task_id,
                "owner": owner,
                "lease_seconds": lease_seconds,
            })
            raise RuntimeError("release backend unavailable")

    lease = ReleaseExceptionStorage()
    controller, task_manager, lifecycle, retry = make_controller_with_lease(task, lease)

    import pytest
    with pytest.raises(RuntimeError, match="release could not be confirmed"):
        controller.recover_task("task-001")

    assert task_manager.get_task("task-001")["status"] == "FAILED"
    assert lifecycle.failed_tasks == ["task-001"]
    assert retry.handled_tasks == ["task-001"]
    assert len(lease.release_calls) == 1

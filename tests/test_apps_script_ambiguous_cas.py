import pytest

from platform_core.storage.apps_script_storage import AppsScriptStorage


class ScriptedStorage(AppsScriptStorage):
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    def _request(self, action, **kwargs):
        self.calls.append((action, kwargs))
        item = next(self.responses)
        if isinstance(item, Exception):
            raise item
        return item


def test_fenced_cas_confirms_write_after_invalid_json_response():
    storage = ScriptedStorage([
        {"found": False, "revision": 0},
        RuntimeError("Storage API returned invalid JSON"),
        {"found": True, "revision": 1, "value": {"saved": True}},
    ])

    result = storage.fenced_atomic_update(
        "probe", lambda current: {"saved": True}, "runner-a", 7
    )

    assert result == {"saved": True}
    assert [call[0] for call in storage.calls] == [
        "get_versioned", "fenced_compare_and_set", "get_versioned"
    ]


def test_fenced_cas_retries_when_ambiguous_write_is_not_present():
    storage = ScriptedStorage([
        {"found": False, "revision": 0},
        RuntimeError("Storage API returned invalid JSON"),
        {"found": False, "revision": 0},
        {"found": False, "revision": 0},
        {"updated": True},
    ])

    result = storage.fenced_atomic_update(
        "probe", lambda current: {"saved": True}, "runner-a", 7
    )

    assert result == {"saved": True}
    assert [call[0] for call in storage.calls] == [
        "get_versioned", "fenced_compare_and_set",
        "get_versioned", "get_versioned", "fenced_compare_and_set"
    ]


def test_fenced_cas_does_not_retry_other_storage_errors():
    storage = ScriptedStorage([
        {"found": False, "revision": 0},
        RuntimeError("Storage API action 'fenced_compare_and_set' failed: STALE_RUNNER_FENCE"),
    ])

    with pytest.raises(RuntimeError, match="STALE_RUNNER_FENCE"):
        storage.fenced_atomic_update(
            "probe", lambda current: {"saved": True}, "runner-a", 7
        )

    assert [call[0] for call in storage.calls] == [
        "get_versioned", "fenced_compare_and_set"
    ]

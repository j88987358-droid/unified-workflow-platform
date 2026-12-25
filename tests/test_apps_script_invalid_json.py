import json

import pytest
import requests

from platform_core.storage.apps_script_storage import AppsScriptStorage


class InvalidJsonResponse:
    status_code = 200
    url = "https://accounts.google.com/ServiceLogin"
    headers = {"Content-Type": "text/html; charset=utf-8"}
    history = [object()]

    def raise_for_status(self):
        return None

    def json(self):
        raise requests.exceptions.JSONDecodeError(
            "not JSON", "<html>private response body</html>", 0
        )


class InvalidJsonSession:
    def post(self, *args, **kwargs):
        return InvalidJsonResponse()


def test_invalid_json_is_not_mislabeled_as_network_error(monkeypatch, capsys):
    monkeypatch.setenv("UWP_STORAGE_DIAGNOSTICS", "true")
    storage = AppsScriptStorage(
        url="https://script.google.com/macros/s/test-deployment/exec",
        token="never-print-this-token",
        session=InvalidJsonSession(),
    )

    with pytest.raises(RuntimeError, match="Storage API returned invalid JSON"):
        storage.health_check()

    output = capsys.readouterr().out
    assert "invalid_json" in output
    assert "status=200" in output
    assert "text/html" in output
    assert "accounts.google.com" in output
    assert "redirect_count=1" in output
    assert "never-print-this-token" not in output
    assert "test-deployment" not in output
    assert "private response body" not in output

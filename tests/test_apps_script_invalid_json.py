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
    def __init__(self):
        self.calls = []

    def post(self, *args, **kwargs):
        self.calls.append({"args": args, "kwargs": kwargs})
        return InvalidJsonResponse()


def test_invalid_json_is_not_mislabeled_as_network_error(monkeypatch, capsys, tmp_path):
    report_path = tmp_path / "diagnostic-report.json"
    monkeypatch.setenv("UWP_STORAGE_DIAGNOSTICS", "true")
    monkeypatch.setenv("UWP_DIAGNOSTIC_REPORT_PATH", str(report_path))
    session = InvalidJsonSession()
    storage = AppsScriptStorage(
        url="https://script.google.com/macros/s/test-deployment/exec",
        token="never-print-this-token",
        session=session,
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
    sent_payload = session.calls[0]["kwargs"]["json"]
    assert sent_payload["action"] == "ping"
    assert len(sent_payload["request_id"]) == 32
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["request_id"] == sent_payload["request_id"]
    assert report["action"] == "ping"
    assert report["category"] == "INVALID_JSON"
    assert report["http_status"] == 200
    assert report["content_type"] == "text/html; charset=utf-8"
    assert "never-print-this-token" not in report_path.read_text(encoding="utf-8")
    assert "test-deployment" not in report_path.read_text(encoding="utf-8")



class ApiRejectedResponse:
    status_code = 200
    url = "https://script.google.com/macros/s/redacted/exec"
    headers = {"Content-Type": "application/json"}
    history = []

    def raise_for_status(self):
        return None

    def json(self):
        return {
            "success": False,
            "request_id": "server-request-123",
            "error": "TYPE_MISMATCH: fencing_token",
            "error_type": "TypeError",
            "stack": "TypeError: fencing_token must be a number\\n    at fencedCompareAndSetValue_ (Code.gs:91)",
        }


class ApiRejectedSession:
    def post(self, *args, **kwargs):
        return ApiRejectedResponse()


def test_server_error_type_and_stack_are_saved_in_diagnostic_report(
    monkeypatch, tmp_path
):
    report_path = tmp_path / "server-error-report.json"
    monkeypatch.setenv("UWP_STORAGE_DIAGNOSTICS", "true")
    monkeypatch.setenv("UWP_DIAGNOSTIC_REPORT_PATH", str(report_path))
    storage = AppsScriptStorage(
        url="https://script.google.com/macros/s/test-deployment/exec",
        token="never-print-this-token",
        session=ApiRejectedSession(),
    )

    with pytest.raises(RuntimeError, match="TYPE_MISMATCH"):
        storage._request(
            "fenced_compare_and_set",
            key="test-key",
            owner="test-owner",
            fencing_token=1,
            expected_revision=0,
            new_value={"safe": True},
        )

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["category"] == "API_REJECTED"
    assert report["server_request_id"] == "server-request-123"
    assert report["server_error_type"] == "TypeError"
    assert report["server_error"] == "TYPE_MISMATCH: fencing_token"
    assert "fencedCompareAndSetValue_" in report["server_stack"]
    assert "Code.gs:91" in report["server_stack"]
    assert "never-print-this-token" not in report_path.read_text(encoding="utf-8")
    assert "test-deployment" not in report_path.read_text(encoding="utf-8")

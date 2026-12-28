import pytest

from platform_core.storage.apps_script_storage import AppsScriptStorage


class MockResponse:

    def __init__(self, data=None, status_code=200, headers=None, url="https://script.google.com/macros/s/test/exec"):
        self.data = data
        self.status_code = status_code
        self.headers = headers or {"Content-Type": "application/json"}
        self.url = url
        self.text = ""

    def raise_for_status(self):
        pass

    def json(self):
        if self.data is None:
            raise ValueError("No JSON body")
        return self.data


class MockSession:

    def __init__(self, response=None):
        self.response = response or {"success": True}
        self.calls = []
        self.get_calls = []

    def post(self, url, json, **kwargs):
        self.calls.append({
            "url": url,
            "payload": json,
            "kwargs": kwargs
        })

        return MockResponse(self.response)
    
    def get(self, url, **kwargs):
        self.get_calls.append({"url": url, "kwargs": kwargs})
        return self.response if isinstance(self.response, MockResponse) else MockResponse(self.response, url=url)


@pytest.fixture
def storage():
    session = MockSession()

    instance = AppsScriptStorage(
        url="https://script.google.com/macros/s/test/exec",
        token="test-token",
        session=session
    )

    return instance, session


def test_lease_start(storage):
    instance, session = storage

    result = instance.lease_start(
        "task-123",
        "runner-1",
        180
    )

    assert result["success"] is True

    payload = session.calls[0]["payload"]

    assert payload["action"] == "lease_start"
    assert payload["task_id"] == "task-123"
    assert payload["owner"] == "runner-1"
    assert payload["lease_seconds"] == 180
    assert payload["token"] == "test-token"


def test_lease_heartbeat(storage):
    instance, session = storage

    instance.lease_heartbeat(
        "task-123",
        "runner-1"
    )

    payload = session.calls[0]["payload"]

    assert payload["action"] == "lease_heartbeat"
    assert payload["task_id"] == "task-123"
    assert payload["owner"] == "runner-1"


def test_lease_check(storage):
    instance, session = storage

    session.response = {
        "success": True,
        "valid": True
    }

    result = instance.lease_check(
        "task-123",
        "runner-1"
    )

    assert result["valid"] is True


def test_lease_release(storage):
    instance, session = storage

    instance.lease_release(
        "task-123",
        "runner-1"
    )

    payload = session.calls[0]["payload"]

    assert payload["action"] == "lease_release"
    assert payload["task_id"] == "task-123"
    assert payload["owner"] == "runner-1"


def test_lease_failure_rejected(storage):
    instance, session = storage

    session.response = {
        "success": False,
        "error": "LEASE_ALREADY_HELD"
    }

    with pytest.raises(RuntimeError):
        instance.lease_start(
            "task-123",
            "runner-2"
        )


def test_existing_storage_methods_preserved(storage):
    instance, session = storage

    instance.set("test-key", {"value": 123})

    payload = session.calls[0]["payload"]

    assert payload["action"] == "set"
    assert payload["key"] == "test-key"
    assert payload["value"] == {"value": 123}


@pytest.mark.parametrize("token", [True, False])
def test_fenced_atomic_update_rejects_boolean_fencing_tokens_before_request(storage, token):
    instance, session = storage

    with pytest.raises(ValueError, match="valid owner and fencing_token"):
        instance.fenced_atomic_update(
            "test-key", lambda value: value, "runner-1", token
        )

    assert session.calls == []


def test_apps_script_302_redirect_is_followed_as_get(storage):
    instance, session = storage

    class RedirectSession(MockSession):
        def post(self, url, json, **kwargs):
            self.calls.append({"url": url, "payload": json, "kwargs": kwargs})
            return MockResponse(
                None, status_code=302,
                headers={"Location": "https://script.googleusercontent.com/macros/echo?user_content_key=test", "Content-Type": "text/html"},
                url=url,
            )

        def get(self, url, **kwargs):
            self.get_calls.append({"url": url, "kwargs": kwargs})
            return MockResponse(
                {"success": True, "status": "CONNECTED"},
                url=url,
            )

    redirect_session = RedirectSession()
    redirected = AppsScriptStorage(
        url="https://script.google.com/macros/s/test/exec",
        token="test-token",
        session=redirect_session,
    )

    assert redirected.health_check() is True
    assert redirect_session.calls[0]["kwargs"]["allow_redirects"] is False
    assert redirect_session.get_calls[0]["url"].startswith("https://script.googleusercontent.com/")
    assert redirect_session.get_calls[0]["kwargs"]["allow_redirects"] is False


def test_apps_script_rejects_redirect_to_unexpected_host(storage):
    instance, session = storage

    class UnsafeRedirectSession(MockSession):
        def post(self, url, json, **kwargs):
            return MockResponse(
                None, status_code=302,
                headers={"Location": "https://example.com/steal", "Content-Type": "text/html"},
                url=url,
            )

    unsafe = AppsScriptStorage(
        url="https://script.google.com/macros/s/test/exec",
        token="test-token",
        session=UnsafeRedirectSession(),
    )
    with pytest.raises(RuntimeError, match="unexpected host"):
        unsafe.health_check()


def test_non_json_response_diagnostics_classify_html_without_logging_body(storage, monkeypatch, capsys):
    instance, session = storage
    monkeypatch.setenv("UWP_STORAGE_DIAGNOSTICS", "true")

    class HtmlResponse(MockResponse):
        def __init__(self):
            super().__init__(None, headers={"Content-Type": "text/html; charset=utf-8"})
            self.text = "<html><head><title>Google Accounts</title></head><body>private marker</body></html>"

    class HtmlSession(MockSession):
        def post(self, url, json, **kwargs):
            self.calls.append({"url": url, "payload": json, "kwargs": kwargs})
            return HtmlResponse()

    instance.session = HtmlSession()
    with pytest.raises(RuntimeError, match="non-JSON"):
        instance.health_check()

    output = capsys.readouterr().out
    assert "html_title_class=google_sign_in" in output
    assert "body_sha256_16=" in output
    assert "private marker" not in output
    assert "test-token" not in output

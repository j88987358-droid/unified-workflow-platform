import json
import os
import time
import uuid
from datetime import datetime, timezone

import requests


class AppsScriptStorage:

    def __init__(self, url, token, timeout=45, session=None):
        if not url or not token:
            raise ValueError("URL and token are required")

        # GitHub Actions secrets may contain accidental surrounding whitespace
        # or copied quote characters. Normalize those without exposing the value.
        url = str(url).strip()
        if len(url) >= 2 and url[0] == url[-1] and url[0] in ("'", '"'):
            url = url[1:-1].strip()

        from urllib.parse import urlsplit
        import re

        parsed_url = urlsplit(url)
        # Google Apps Script deployments can use the standard consumer URL,
        # the account-scoped URL, or the Google Workspace domain URL. Some
        # copied deployment links also include a query string or trailing slash.
        deployment_path = parsed_url.path.rstrip("/")
        valid_deployment_path = any(
            re.fullmatch(pattern, deployment_path)
            for pattern in (
                r"/macros/s/[^/]+/exec",
                r"/macros/u/\d+/s/[^/]+/exec",
                r"/a/macros/[^/]+/[^/]+/exec",
            )
        )
        if (
            parsed_url.scheme != "https"
            or parsed_url.netloc != "script.google.com"
            or not valid_deployment_path
            or parsed_url.fragment
        ):
            # Emit only structural metadata. Never log the deployment ID,
            # query string, token, or full secret URL.
            safe_segments = []
            for segment in parsed_url.path.strip("/").split("/"):
                if segment in {"macros", "s", "u", "a", "exec"} or segment.isdigit():
                    safe_segments.append(segment)
                elif segment:
                    safe_segments.append("<redacted>")
            path_shape = "/" + "/".join(safe_segments)
            raise ValueError(
                "Invalid Google Apps Script URL "
                f"(scheme={parsed_url.scheme or '<missing>'}, "
                f"host={parsed_url.netloc or '<missing>'}, "
                f"path_shape={path_shape or '<empty>'}, "
                f"query_present={bool(parsed_url.query)}, "
                f"fragment_present={bool(parsed_url.fragment)})"
            )

        self.url = url
        self.token = token
        self.timeout = timeout
        self.session = session or requests.Session()
        self._monitoring_fencing_context = None

    def _write_diagnostic(self, request_id, action, category, error_type,
                          started, response=None):
        """Write a secret-free failure record for GitHub Actions artifacts."""
        if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() != "true":
            return
        from urllib.parse import urlsplit

        final_url = getattr(response, "url", "") if response is not None else ""
        parsed = urlsplit(final_url)
        headers = getattr(response, "headers", {}) if response is not None else {}
        history = getattr(response, "history", []) if response is not None else []
        report = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "request_id": request_id,
            "action": action,
            "category": category,
            "error_type": error_type,
            "http_status": getattr(response, "status_code", None) if response is not None else None,
            "content_type": headers.get("Content-Type") if hasattr(headers, "get") else None,
            "final_host": parsed.netloc or None,
            "redirect_count": len(history),
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
        # Server-side Apps Script errors are already sanitized before they
        # are returned. Preserve their correlation and stack evidence.
        if isinstance(response, dict):
            for field in ("request_id", "error_type", "error", "stack"):
                value = response.get(field)
                if isinstance(value, str) and value:
                    report["server_" + field] = value[:1800]
        path = os.environ.get("UWP_DIAGNOSTIC_REPORT_PATH", "diagnostic-report.json")
        try:
            with open(path, "w", encoding="utf-8") as diagnostic_file:
                json.dump(report, diagnostic_file, ensure_ascii=False, indent=2)
                diagnostic_file.write("\n")
        except OSError as write_error:
            print(
                "Apps Script diagnostic_report_write_failed "
                f"request_id={request_id} error_type={type(write_error).__name__}"
            )

    def _request(self, action, key=None, value=None, **extra):
        if not isinstance(action, str) or not action.strip():
            raise ValueError("action must be a non-empty string")
        request_id = uuid.uuid4().hex
        payload = {
            "token": self.token,
            "action": action,
            "request_id": request_id,
        }

        if key is not None:
            payload["key"] = key

        if value is not None:
            payload["value"] = value

        payload.update(extra)

        started = time.monotonic()
        try:
            # Retry only an explicit, retryable Apps Script lock-busy response.
            # Never replay ambiguous network failures: a POST may already have committed.
            max_lock_attempts = 5
            for lock_attempt in range(max_lock_attempts):
                response = self.session.post(
                    self.url,
                    json=payload,
                    timeout=self.timeout,
                    allow_redirects=True
                )
                response.raise_for_status()
                result = response.json()

                lock_busy = (
                    isinstance(result, dict)
                    and not result.get("success")
                    and (
                        result.get("error") == "LOCK_BUSY"
                        or result.get("code") == "LOCK_BUSY"
                    )
                    and result.get("retryable") is True
                )
                if not lock_busy or lock_attempt == max_lock_attempts - 1:
                    break

                delay_seconds = min(0.5 * (2 ** lock_attempt), 4.0)
                if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                    print(
                        f"Apps Script action={action} lock_busy_retry="
                        f"{lock_attempt + 1}/{max_lock_attempts - 1} "
                        f"delay={delay_seconds:.1f}s"
                    )
                time.sleep(delay_seconds)

            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                print(f"Apps Script action={action} elapsed={time.monotonic() - started:.2f}s")

        except ValueError as exc:
            # requests JSONDecodeError can also inherit RequestException.
            # Catch it first and report only safe response metadata.
            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                from urllib.parse import urlsplit

                response_obj = locals().get("response")
                self._write_diagnostic(
                    request_id, action, "INVALID_JSON", type(exc).__name__,
                    started, response_obj,
                )
                final_url = getattr(response_obj, "url", "") if response_obj else ""
                parsed = urlsplit(final_url)
                history = getattr(response_obj, "history", []) if response_obj else []
                # Extract only a short, classified error hint from HTML responses.
                # Never print the raw body, deployment URL, token, account details,
                # or arbitrary page content into GitHub Actions logs.
                body_hint = "none"
                if response_obj is not None:
                    import html
                    import re

                    body = getattr(response_obj, "text", "") or ""
                    title_match = re.search(
                        r"<title[^>]*>(.*?)</title>", body,
                        flags=re.IGNORECASE | re.DOTALL,
                    )
                    title = html.unescape(title_match.group(1)) if title_match else ""
                    title = re.sub(r"<[^>]+>", " ", title)
                    title = re.sub(r"\s+", " ", title).strip()[:80]

                    error_match = re.search(
                        r"(Exception|ReferenceError|TypeError|SyntaxError|"
                        r"Authorization required|You do not have permission|"
                        r"Script function not found|Service invoked too many times|"
                        r"Exceeded maximum execution time)[^<\r\n]{0,160}",
                        body,
                        flags=re.IGNORECASE,
                    )
                    error_hint = html.unescape(error_match.group(0)) if error_match else ""
                    error_hint = re.sub(r"<[^>]+>", " ", error_hint)
                    error_hint = re.sub(r"\s+", " ", error_hint).strip()
                    error_hint = error_hint.replace(self.token, "<redacted>")
                    error_hint = error_hint.replace(self.url, "<redacted>")
                    # Suppress email addresses and long opaque identifiers.
                    error_hint = re.sub(
                        r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
                        "<redacted-email>", error_hint,
                    )
                    error_hint = re.sub(r"\b[A-Za-z0-9_-]{32,}\b", "<redacted-id>", error_hint)
                    if error_hint:
                        body_hint = error_hint[:180]
                    elif title:
                        body_hint = f"title:{title}"

                print(
                    "Apps Script invalid_json "
                    f"action={action} "
                    f"status={getattr(response_obj, 'status_code', 'unknown')} "
                    f"content_type={getattr(response_obj, 'headers', {}).get('Content-Type', 'unknown')} "
                    f"final_host={parsed.netloc or 'unknown'} "
                    f"redirect_count={len(history)} "
                    f"body_hint={body_hint!r} "
                    f"elapsed={time.monotonic() - started:.2f}s"
                )
            raise RuntimeError(
                f"Storage API returned invalid JSON (request_id={request_id})"
            ) from exc

        except requests.RequestException as exc:
            response_obj = locals().get("response")
            self._write_diagnostic(
                request_id, action, "HTTP_OR_NETWORK_ERROR", type(exc).__name__,
                started, response_obj,
            )
            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                print(f"Apps Script action={action} failed_after={time.monotonic() - started:.2f}s error_type={type(exc).__name__}")
            raise RuntimeError(
                f"Storage network error: {type(exc).__name__}"
            ) from exc

        if not isinstance(result, dict):
            self._write_diagnostic(
                request_id, action, "INVALID_RESPONSE_TYPE", type(result).__name__,
                started, locals().get("response"),
            )
            raise RuntimeError(
                f"Storage API returned an invalid response (request_id={request_id})"
            )

        if not result.get("success"):
            # Include the operation name in failures so staging diagnostics can
            # identify which backend action is missing without exposing secrets.
            api_error = result.get("error", "Storage API operation failed")
            self._write_diagnostic(
                request_id, action, "API_REJECTED", str(api_error)[:100],
                started, result,
            )
            raise RuntimeError(
                f"Storage API action '{action}' failed: {api_error} (request_id={request_id})"
            )

        return result

    # Existing storage operations

    def get(self, key):
        result = self._request("get", key=key)

        if not result.get("found"):
            return None

        return result.get("value")

    def set(self, key, value):
        return self._request(
            "set",
            key=key,
            value=value
        )

    def atomic_update(self, key, updater, max_retries=10):
        """Update a key with server-side compare-and-set and bounded retries.

        The updater can run more than once after a conflict; avoid side effects.
        """
        if not callable(updater):
            raise TypeError("updater must be callable")
        if not isinstance(max_retries, int) or max_retries < 1:
            raise ValueError("max_retries must be a positive integer")

        for _ in range(max_retries):
            current = self._request("get_versioned", key=key)
            value = current.get("value") if current.get("found") else None
            revision = current.get("revision", 0)
            updated_value = updater(value)
            result = self._request(
                "compare_and_set", key=key,
                expected_revision=revision, new_value=updated_value,
            )
            if result.get("updated"):
                return updated_value
            if not result.get("conflict"):
                raise RuntimeError("Storage compare-and-set failed")
        raise RuntimeError(
            f"Storage update conflict: exceeded {max_retries} retries for {key!r}"
        )

    def fenced_atomic_update(self, key, updater, owner, fencing_token, max_retries=10):
        """Mutate a key only while the supplied global runner fence is current.

        Lease validation and the CAS write happen under one Apps Script ScriptLock.
        """
        if not callable(updater):
            raise TypeError("updater must be callable")
        if not owner or type(fencing_token) is not int or fencing_token < 1:
            raise ValueError("valid owner and fencing_token are required")
        if not isinstance(max_retries, int) or max_retries < 1:
            raise ValueError("max_retries must be a positive integer")
        for _ in range(max_retries):
            current = self._request("get_versioned", key=key)
            value = current.get("value") if current.get("found") else None
            revision = current.get("revision", 0)
            updated_value = updater(value)
            result = self._request(
                "fenced_compare_and_set", key=key, owner=owner,
                fencing_token=fencing_token, expected_revision=revision,
                new_value=updated_value,
            )
            if result.get("updated"):
                return updated_value
            if not result.get("conflict"):
                raise RuntimeError("Fenced storage update was rejected")
        raise RuntimeError(f"Fenced storage update conflict: exceeded {max_retries} retries for {key!r}")

    def delete(self, key):
        return self._request("delete", key=key)

    def health_check(self):
        result = self._request("ping")
        return result.get("status") == "CONNECTED"

    # Execution Lease operations

    def lease_start(self, task_id, owner, lease_seconds=180):
        return self._request(
            "lease_start",
            task_id=task_id,
            owner=owner,
            lease_seconds=lease_seconds
        )

    def lease_heartbeat(self, task_id, owner, lease_seconds=180):
        return self._request(
            "lease_heartbeat",
            task_id=task_id,
            owner=owner,
            lease_seconds=lease_seconds
        )

    def lease_check(self, task_id, owner, lease_seconds=180):
        return self._request(
            "lease_check",
            task_id=task_id,
            owner=owner,
            lease_seconds=lease_seconds
        )

    def lease_release(self, task_id, owner, lease_seconds=180):
        return self._request(
            "lease_release",
            task_id=task_id,
            owner=owner,
            lease_seconds=lease_seconds
            )

    def lease_inspect(self, task_id):
        return self._request(
            "lease_inspect",
            task_id=task_id,
        )

    # Global runner lease operations. The Apps Script ScriptLock makes each
    # transition atomic across all clients using this deployment.
    def runner_lease_acquire(self, owner, lease_seconds=180):
        return self._request(
            "runner_lease_acquire", owner=owner, lease_seconds=lease_seconds
        )

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        return self._request(
            "runner_lease_heartbeat", owner=owner,
            fencing_token=fencing_token, lease_seconds=lease_seconds,
        )

    def runner_lease_check(self, owner, fencing_token):
        return self._request(
            "runner_lease_check", owner=owner, fencing_token=fencing_token,
        )

    def runner_lease_release(self, owner, fencing_token):
        return self._request(
            "runner_lease_release", owner=owner, fencing_token=fencing_token,
        )

    def set_monitoring_fencing_context(self, owner, fencing_token):
        if not owner or type(fencing_token) is not int or fencing_token < 1:
            raise ValueError("valid owner and fencing_token are required")
        self._monitoring_fencing_context = (str(owner), fencing_token)

    def _monitoring_fence_payload(self):
        if self._monitoring_fencing_context is None:
            raise RuntimeError("Monitoring writes require an active runner fencing context")
        owner, fencing_token = self._monitoring_fencing_context
        return {"owner": owner, "fencing_token": fencing_token}

    # Durable monitoring records. The Apps Script backend performs each
    # upsert under ScriptLock and keys records by normalized source + source_id.
    def monitor_upsert(self, record):
        # Log URL-format booleans at the final Python storage boundary without
        # printing source URLs, titles, payloads, or credentials.
        url = record.get("url") if isinstance(record, dict) else None
        raw_payload = record.get("raw_payload") if isinstance(record, dict) else None
        raw_url = raw_payload.get("url") if isinstance(raw_payload, dict) else None
        url_is_markdown = (
            isinstance(url, str) and url.lstrip().startswith("[") and "](" in url
        )
        raw_url_is_markdown = (
            isinstance(raw_url, str) and raw_url.lstrip().startswith("[") and "](" in raw_url
        )
        source = str(record.get("source", "unknown")) if isinstance(record, dict) else "unknown"
        print(
            "storage_monitor_url_audit "
            f"source={source} url_markdown={url_is_markdown} "
            f"raw_payload_url_markdown={raw_url_is_markdown}"
        )
        return self._request("monitor_upsert", record=record, **self._monitoring_fence_payload())

    def monitor_analysis_upsert(self, record):
        return self._request("monitor_analysis_upsert", record=record, **self._monitoring_fence_payload())

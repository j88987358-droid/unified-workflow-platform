import os
import time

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

    def _post_with_google_redirects(self, payload):
        """POST to Apps Script and explicitly follow its ContentService redirect.

        Apps Script commonly returns a 302 to script.googleusercontent.com.
        Requests normally rewrites a POST to GET for 302/303; doing that
        explicitly makes the behavior observable and bounds redirect handling.
        """
        from urllib.parse import urljoin, urlsplit

        response = self.session.post(
            self.url,
            json=payload,
            timeout=self.timeout,
            allow_redirects=False,
        )
        redirects = 0
        while response.status_code in (301, 302, 303, 307, 308):
            if redirects >= 5:
                raise RuntimeError("Apps Script redirect limit exceeded")
            location = response.headers.get("Location")
            if not location:
                raise RuntimeError("Apps Script redirect response omitted Location")
            target = urljoin(getattr(response, "url", self.url), location)
            parsed = urlsplit(target)
            if parsed.scheme != "https" or parsed.netloc not in {
                "script.google.com", "script.googleusercontent.com"
            }:
                raise RuntimeError(
                    "Apps Script redirected to an unexpected host "
                    f"(host={parsed.netloc or 'unknown'})"
                )
            redirects += 1
            if response.status_code in (301, 302, 303):
                response = self.session.get(
                    target, timeout=self.timeout, allow_redirects=False
                )
            else:
                response = self.session.post(
                    target, json=payload, timeout=self.timeout,
                    allow_redirects=False,
                )
        return response, redirects

    def _request(self, action, key=None, value=None, **extra):
        payload = {"token": self.token, "action": action}
        if key is not None:
            payload["key"] = key
        if value is not None:
            payload["value"] = value
        payload.update(extra)

        started = time.monotonic()
        response = None
        try:
            response, redirect_count = self._post_with_google_redirects(payload)
            response.raise_for_status()
            content_type = response.headers.get("Content-Type", "").lower()
            if "json" not in content_type:
                from urllib.parse import urlsplit
                final_host = urlsplit(getattr(response, "url", "")).netloc or "unknown"
                if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                    import hashlib
                    import re
                    body = getattr(response, "text", "") or ""
                    title_match = re.search(r"<title[^>]*>(.*?)</title>", body, re.IGNORECASE | re.DOTALL)
                    title = re.sub(r"\\s+", " ", title_match.group(1)).strip().lower() if title_match else ""
                    if "google accounts" in title or "sign in" in title:
                        title_class = "google_sign_in"
                    elif "apps script" in title:
                        title_class = "apps_script_page"
                    elif "error" in title or "exception" in title:
                        title_class = "error_page"
                    else:
                        title_class = "other_or_missing"
                    body_fingerprint = hashlib.sha256(body.encode("utf-8", "replace")).hexdigest()[:16]
                    print(
                        "Apps Script non_json_response "
                        f"action={action} status={response.status_code} "
                        f"content_type={content_type or 'missing'} "
                        f"final_host={final_host} redirect_count={redirect_count} "
                        f"html_title_class={title_class} body_chars={len(body)} "
                        f"body_sha256_16={body_fingerprint} "
                        f"elapsed={time.monotonic() - started:.2f}s"
                    )
                raise RuntimeError("Storage API returned non-JSON response")
            result = response.json()
            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                print(
                    f"Apps Script action={action} status={response.status_code} "
                    f"redirect_count={redirect_count} "
                    f"elapsed={time.monotonic() - started:.2f}s"
                )
        except ValueError as exc:
            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                from urllib.parse import urlsplit
                final_url = getattr(response, "url", "") if response else ""
                parsed = urlsplit(final_url)
                print(
                    "Apps Script invalid_json "
                    f"action={action} "
                    f"status={getattr(response, 'status_code', 'unknown')} "
                    f"content_type={getattr(response, 'headers', {}).get('Content-Type', 'unknown')} "
                    f"final_host={parsed.netloc or 'unknown'} "
                    f"elapsed={time.monotonic() - started:.2f}s"
                )
            raise RuntimeError("Storage API returned invalid JSON") from exc
        except requests.RequestException as exc:
            if os.environ.get("UWP_STORAGE_DIAGNOSTICS", "").lower() == "true":
                print(
                    f"Apps Script action={action} "
                    f"failed_after={time.monotonic() - started:.2f}s "
                    f"error_type={type(exc).__name__}"
                )
            raise RuntimeError(
                f"Storage network error: {type(exc).__name__}"
            ) from exc

        if not isinstance(result, dict):
            raise RuntimeError("Storage API returned an invalid response")
        if not result.get("success"):
            api_error = result.get("error", "Storage API operation failed")
            raise RuntimeError(
                f"Storage API action '{action}' failed: {api_error}"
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
            try:
                result = self._request(
                    "fenced_compare_and_set", key=key, owner=owner,
                    fencing_token=fencing_token, expected_revision=revision,
                    new_value=updated_value,
                )
            except RuntimeError as exc:
                # Apps Script can commit the Sheet write but fail to deliver
                # its JSON response. Never blindly replay an ambiguous CAS:
                # read the versioned key first and accept only an observed
                # revision advance containing the exact intended value.
                if str(exc) not in {
                    "Storage API returned invalid JSON",
                    "Storage API returned non-JSON response",
                }:
                    raise
                confirmed = self._request("get_versioned", key=key)
                confirmed_revision = confirmed.get("revision", 0)
                if (
                    confirmed.get("found")
                    and confirmed_revision > revision
                    and confirmed.get("value") == updated_value
                ):
                    return updated_value
                # A non-JSON response is ambiguous: do not replay a CAS write.
                # The read-back did not prove it committed, so fail once with
                # a clear diagnostic rather than issuing duplicate writes.
                raise RuntimeError(
                    "Fenced CAS response was ambiguous; read-back did not confirm the write"
                ) from exc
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

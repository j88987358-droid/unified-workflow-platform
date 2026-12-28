#!/usr/bin/env python3
"""Safe, one-shot diagnostics for the UWP Google Apps Script staging endpoint.

Never prints the deployment URL, token, request payload, response cookies, or full
HTML. It reports response metadata and a short sanitized HTML text excerpt.
This script performs one isolated staging CAS write and then attempts cleanup.
"""
import html
import json
import os
import re
import sys
from html.parser import HTMLParser
from uuid import uuid4
from urllib.parse import urlsplit

import requests


class TextExtractor(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []
        self.in_title = False
        self.title = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "title":
            self.in_title = True

    def handle_endtag(self, tag):
        if tag.lower() == "title":
            self.in_title = False

    def handle_data(self, data):
        value = " ".join(data.split())
        if value:
            self.parts.append(value)
            if self.in_title:
                self.title.append(value)


def sanitize_excerpt(content, token, deployment_url):
    parser = TextExtractor()
    try:
        parser.feed(content[:12000])
    except Exception:
        pass
    text = " ".join(parser.parts)
    for secret in (token, deployment_url):
        if secret:
            text = text.replace(secret, "[REDACTED]")
    text = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", "[EMAIL]", text)
    text = re.sub(r"https?://\S+", "[URL]", text)
    text = re.sub(r"\b[A-Za-z0-9_-]{28,}\b", "[LONG_ID]", text)
    text = re.sub(r"\s+", " ", text).strip()
    return {
        "html_title": " ".join(parser.title)[:120] or None,
        "html_text_excerpt": text[:320] or None,
    }


def path_shape(path):
    parts = []
    for part in path.strip("/").split("/"):
        if part in {"macros", "s", "u", "a", "exec"} or part.isdigit():
            parts.append(part)
        elif part:
            parts.append("[REDACTED]")
    return "/" + "/".join(parts) if parts else "/"


class Endpoint:
    def __init__(self, url, token):
        self.url = url
        self.token = token
        self.session = requests.Session()

    def call(self, action, **fields):
        payload = {"token": self.token, "action": action, **fields}
        response = self.session.post(
            self.url, json=payload, timeout=45, allow_redirects=True
        )
        parsed = urlsplit(response.url)
        history = [
            {
                "status": item.status_code,
                "host": urlsplit(item.url).netloc or None,
            }
            for item in response.history
        ]
        metadata = {
            "action": action,
            "http_status": response.status_code,
            "content_type": response.headers.get("Content-Type", "unknown"),
            "final_host": parsed.netloc or None,
            "final_path_shape": path_shape(parsed.path),
            "redirect_chain": history,
            "redirect_count": len(response.history),
        }
        try:
            data = response.json()
            metadata["json_valid"] = isinstance(data, dict)
            metadata["api_success"] = data.get("success") if isinstance(data, dict) else None
            if isinstance(data, dict) and data.get("error"):
                metadata["api_error"] = str(data["error"])[:180]
            metadata["data"] = data if isinstance(data, dict) else None
        except (ValueError, requests.exceptions.JSONDecodeError):
            metadata["json_valid"] = False
            metadata.update(sanitize_excerpt(response.text, self.token, self.url))
            metadata["data"] = None
        if response.status_code >= 400:
            metadata["http_error"] = True
        return metadata


def main():
    url = os.environ.get("STAGING_APPS_SCRIPT_URL", "").strip()
    token = os.environ.get("STAGING_APPS_SCRIPT_TOKEN", "")
    if not url or not token:
        raise RuntimeError("Required staging credentials are missing")
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc != "script.google.com" or not parsed.path.endswith("/exec"):
        raise RuntimeError("Staging URL must be a Google Apps Script HTTPS /exec deployment URL")

    api = Endpoint(url, token)
    report = {
        "diagnostic_id": uuid4().hex,
        "target": "staging_apps_script",
        "credential_values_printed": False,
        "checks": [],
        "conclusion": [],
    }
    lease_owner = "uwp-diagnostic-" + report["diagnostic_id"]
    key = "uwp:diagnostic:" + report["diagnostic_id"]
    lease_token = None
    write_expected = {"diagnostic_id": report["diagnostic_id"], "probe": "fenced_cas"}

    def check(action, **fields):
        result = api.call(action, **fields)
        report["checks"].append({k: v for k, v in result.items() if k != "data"})
        return result

    try:
        ping = check("ping")
        if not ping.get("json_valid") or ping.get("api_success") is not True:
            report["conclusion"].append("PING_FAILED: endpoint did not return a successful JSON ping.")
            return finish(report, 1)

        lease = check("runner_lease_acquire", owner=lease_owner, lease_seconds=180)
        lease_data = lease.get("data") or {}
        if not lease.get("json_valid") or lease.get("api_success") is not True or lease_data.get("acquired") is not True:
            report["conclusion"].append("LEASE_ACQUIRE_FAILED: inspect the response metadata and Apps Script Executions.")
            return finish(report, 1)
        lease_token = lease_data.get("fencing_token")
        if type(lease_token) is not int or lease_token < 1:
            report["conclusion"].append("LEASE_TOKEN_INVALID: acquire response did not include a valid fencing token.")
            return finish(report, 1)

        before = check("get_versioned", key=key)
        before_data = before.get("data") or {}
        if not before.get("json_valid") or before.get("api_success") is not True:
            report["conclusion"].append("GET_VERSIONED_FAILED: endpoint could not read the diagnostic key.")
            return finish(report, 1)
        expected_revision = before_data.get("revision", 0)

        cas = check(
            "fenced_compare_and_set",
            key=key,
            owner=lease_owner,
            fencing_token=lease_token,
            expected_revision=expected_revision,
            new_value=write_expected,
        )
        after = check("get_versioned", key=key)
        after_data = after.get("data") or {}
        persisted = (
            after.get("json_valid")
            and after.get("api_success") is True
            and after_data.get("found") is True
            and after_data.get("value") == write_expected
            and after_data.get("revision", 0) > expected_revision
        )
        report["fenced_cas_persisted"] = bool(persisted)

        if not cas.get("json_valid"):
            if persisted:
                report["conclusion"].append(
                    "CAS_RESPONSE_DELIVERY_FAILURE: the fenced write persisted in Sheets, but the CAS HTTP response was not JSON. Investigate Apps Script response delivery/runtime after the write."
                )
            else:
                report["conclusion"].append(
                    "CAS_NOT_CONFIRMED: the CAS response was not JSON and read-back did not prove the write. Use the sanitized HTML excerpt and Apps Script Executions to identify auth, deployment, runtime, or routing failure."
                )
            return finish(report, 1)
        if cas.get("api_success") is not True:
            report["conclusion"].append(
                "CAS_REJECTED: Apps Script returned JSON but rejected the action. The api_error field identifies the backend rejection."
            )
            return finish(report, 1)
        if not (cas.get("data") or {}).get("updated"):
            report["conclusion"].append(
                "CAS_CONFLICT: Apps Script returned valid JSON but did not update the expected revision."
            )
            return finish(report, 1)
        if not persisted:
            report["conclusion"].append(
                "CAS_READBACK_MISMATCH: CAS reported success but the following read did not confirm the exact value and a higher revision."
            )
            return finish(report, 1)

        report["conclusion"].append(
            "PASS: ping, runner lease, fenced CAS response, and Sheets read-back all returned valid JSON and matched."
        )
        return finish(report, 0)
    finally:
        try:
            cleanup = api.call("delete", key=key)
            print("Diagnostic key cleanup: " + json.dumps({
                "json_valid": cleanup.get("json_valid"),
                "api_success": cleanup.get("api_success"),
                "deleted": (cleanup.get("data") or {}).get("deleted"),
            }, sort_keys=True))
        except Exception as exc:
            print("Diagnostic key cleanup failed: " + type(exc).__name__)
        if lease_token is not None:
            try:
                release = api.call(
                    "runner_lease_release",
                    owner=lease_owner,
                    fencing_token=lease_token,
                )
                report["cleanup"] = {
                    "lease_release_json_valid": release.get("json_valid"),
                    "lease_release_api_success": release.get("api_success"),
                    "lease_released": (release.get("data") or {}).get("released"),
                }
            except Exception as exc:
                report["cleanup"] = {"lease_release_error_type": type(exc).__name__}


def finish(report, exit_code):
    os.makedirs("diagnostics", exist_ok=True)
    path = "diagnostics/apps-script-diagnostic-report.json"
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, sort_keys=True)
    print("UWP_APPS_SCRIPT_DIAGNOSTIC_REPORT")
    print(json.dumps(report, indent=2, sort_keys=True))
    print("Report artifact path: " + path)
    return exit_code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        safe = {
            "diagnostic_status": "ABORTED",
            "error_type": type(exc).__name__,
            "error": str(exc)[:200],
            "credential_values_printed": False,
        }
        print(json.dumps(safe, sort_keys=True))
        sys.exit(2)

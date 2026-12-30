import json
import os
import secrets
import sys
import requests

URL = os.environ["STAGING_APPS_SCRIPT_URL"]
TOKEN = os.environ["STAGING_APPS_SCRIPT_TOKEN"]
TIMEOUT = 45

def post(action, **fields):
    payload = {"token": TOKEN, "action": action, **fields}
    response = requests.post(URL, json=payload, timeout=TIMEOUT, allow_redirects=True)
    response.raise_for_status()
    try:
        data = response.json()
    except ValueError as exc:
        raise RuntimeError("Apps Script returned non-JSON response") from exc
    if not isinstance(data, dict):
        raise RuntimeError("Apps Script returned invalid response shape")
    return data

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

owner = "uwp-staging-lease-test-" + secrets.token_hex(8)
lease_seconds = 90
first_token = None
second_token = None

try:
    first = post("runner_lease_acquire", owner=owner, lease_seconds=lease_seconds)
    require(first.get("success") is True and first.get("acquired") is True,
            "Initial lease acquisition failed: " + json.dumps(first))
    first_token = first.get("fencing_token")
    require(type(first_token) is int and first_token > 0, "Missing valid first fencing token")
    print("PASS: initial lease acquired")

    duplicate = post("runner_lease_acquire", owner=owner, lease_seconds=lease_seconds)
    require(duplicate.get("success") is True and duplicate.get("acquired") is False,
            "Duplicate active-owner acquisition was not rejected: " + json.dumps(duplicate))
    print("PASS: duplicate active-owner acquisition rejected")

    release = post("runner_lease_release", owner=owner, fencing_token=first_token)
    require(release.get("success") is True, "Initial lease release failed: " + json.dumps(release))
    first_token = None
    print("PASS: initial lease released")

    second = post("runner_lease_acquire", owner=owner + "-replacement", lease_seconds=lease_seconds)
    require(second.get("success") is True and second.get("acquired") is True,
            "Replacement lease acquisition failed: " + json.dumps(second))
    second_token = second.get("fencing_token")
    require(type(second_token) is int and second_token > 0, "Missing valid replacement fencing token")
    require(second_token > first.get("fencing_token"),
            "Fencing token did not increase after reacquisition")
    print("PASS: replacement lease acquired with higher fencing token")

    stale = post(
        "fenced_compare_and_set",
        key="__uwp_staging_lease_safety_probe__:" + secrets.token_hex(8),
        owner=owner,
        fencing_token=first.get("fencing_token"),
        expected_revision=0,
        new_value={"probe": "must-not-write"},
    )
    require(stale.get("success") is False,
            "Stale fencing token was unexpectedly accepted: " + json.dumps(stale))
    print("PASS: stale fencing token rejected without writing probe data")

    cleanup = post("runner_lease_release", owner=owner + "-replacement",
                   fencing_token=second_token)
    require(cleanup.get("success") is True, "Replacement lease cleanup failed: " + json.dumps(cleanup))
    second_token = None
    print("PASS: replacement lease released; cleanup complete")
    print("STAGING_LEASE_SAFETY_TEST=PASS")
except Exception as exc:
    print("STAGING_LEASE_SAFETY_TEST=FAIL")
    print("ERROR:", str(exc))
    raise
finally:
    if first_token is not None:
        try:
            post("runner_lease_release", owner=owner, fencing_token=first_token)
            print("Cleanup: first lease release attempted")
        except Exception:
            print("WARNING: first lease cleanup failed; lease will expire automatically")
    if second_token is not None:
        try:
            post("runner_lease_release", owner=owner + "-replacement",
                 fencing_token=second_token)
            print("Cleanup: replacement lease release attempted")
        except Exception:
            print("WARNING: replacement lease cleanup failed; lease will expire automatically")

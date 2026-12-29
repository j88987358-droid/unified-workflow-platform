import requests


class AppsScriptStorage:

    def __init__(self, url, token, timeout=45, session=None):
        if not url or not token:
            raise ValueError("URL and token are required")

        if not url.startswith("https://script.google.com/"):
            raise ValueError("Invalid Google Apps Script URL")

        self.url = url
        self.token = token
        self.timeout = timeout
        self.session = session or requests.Session()

    def _request(self, action, key=None, value=None, **extra):
        payload = {
            "token": self.token,
            "action": action
        }

        if key is not None:
            payload["key"] = key

        if value is not None:
            payload["value"] = value

        payload.update(extra)

        try:
            response = self.session.post(
                self.url,
                json=payload,
                timeout=self.timeout,
                allow_redirects=True
            )

            response.raise_for_status()
            result = response.json()

        except requests.RequestException as exc:
            raise RuntimeError(
                f"Storage network error: {exc}"
            ) from exc

        except ValueError as exc:
            raise RuntimeError(
                "Storage API returned invalid JSON"
            ) from exc

        if not isinstance(result, dict):
            raise RuntimeError(
                "Storage API returned an invalid response"
            )

        if not result.get("success"):
            raise RuntimeError(
                result.get("error", "Storage API operation failed")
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


    # Compare-and-set operations used by public-source scheduler state.
    def atomic_update(self, key, updater, max_retries=10):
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
                "compare_and_set",
                key=key,
                expected_revision=revision,
                new_value=updated_value,
            )
            if result.get("updated"):
                return updated_value
            if not result.get("conflict"):
                raise RuntimeError("Storage compare-and-set failed")
        raise RuntimeError(
            f"Storage update conflict: exceeded {max_retries} retries for {key!r}"
        )

    def fenced_atomic_update(
        self, key, updater, owner, fencing_token, max_retries=10
    ):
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
                "fenced_compare_and_set",
                key=key,
                owner=owner,
                fencing_token=fencing_token,
                expected_revision=revision,
                new_value=updated_value,
            )
            if result.get("updated"):
                return updated_value
            if not result.get("conflict"):
                raise RuntimeError("Fenced storage update was rejected")
        raise RuntimeError(
            f"Fenced storage update conflict: exceeded {max_retries} retries for {key!r}"
        )

    def fenced_atomic_update_current(self, key, updater, max_retries=10):
        """Atomically update a key using the active global-runner fencing context."""
        context = getattr(self, "_monitoring_fencing_context", None)
        if context is None:
            raise RuntimeError(
                "Persistent state writes require an active runner fencing context"
            )
        owner, fencing_token = context
        return self.fenced_atomic_update(
            key, updater, owner=owner, fencing_token=fencing_token,
            max_retries=max_retries,
        )

    # Global runner lease API. These actions are serialized by Apps Script.
    def runner_lease_acquire(self, owner, lease_seconds=180):
        return self._request(
            "runner_lease_acquire", owner=owner, lease_seconds=lease_seconds
        )

    def runner_lease_heartbeat(self, owner, fencing_token, lease_seconds=180):
        return self._request(
            "runner_lease_heartbeat",
            owner=owner,
            fencing_token=fencing_token,
            lease_seconds=lease_seconds,
        )

    def runner_lease_check(self, owner, fencing_token):
        return self._request(
            "runner_lease_check", owner=owner, fencing_token=fencing_token
        )

    def runner_lease_release(self, owner, fencing_token):
        return self._request(
            "runner_lease_release", owner=owner, fencing_token=fencing_token
        )

    # Monitoring writes must carry the currently held global runner fence.
    def set_monitoring_fencing_context(self, owner, fencing_token):
        if not owner or type(fencing_token) is not int or fencing_token < 1:
            raise ValueError("valid owner and fencing_token are required")
        self._monitoring_fencing_context = (str(owner), fencing_token)

    def clear_monitoring_fencing_context(self):
        """Remove the local runner fence after the global lease is released."""
        self._monitoring_fencing_context = None

    def _monitoring_fence_payload(self):
        context = getattr(self, "_monitoring_fencing_context", None)
        if context is None:
            raise RuntimeError(
                "Monitoring writes require an active runner fencing context"
            )
        owner, fencing_token = context
        return {"owner": owner, "fencing_token": fencing_token}

    def monitor_upsert(self, record):
        if not isinstance(record, dict):
            raise TypeError("record must be a dictionary")
        return self._request(
            "monitor_upsert",
            record=record,
            **self._monitoring_fence_payload(),
        )

    def monitor_analysis_upsert(self, record):
        if not isinstance(record, dict):
            raise TypeError("record must be a dictionary")
        return self._request(
            "monitor_analysis_upsert",
            record=record,
            **self._monitoring_fence_payload(),
        )

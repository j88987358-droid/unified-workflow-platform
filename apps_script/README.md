# Google Apps Script persistence backend

This directory contains the server-side Web App endpoint consumed by `platform_core/storage/apps_script_storage.py`.

## Configure

1. Create/open the Google Spreadsheet used for platform persistence.
2. Open **Extensions → Apps Script** and paste `Code.gs` into the project.
3. In **Project Settings → Script Properties**, add:
   - `UWP_SPREADSHEET_ID`: the spreadsheet ID from its URL.
   - `UWP_API_TOKEN`: a long random secret (at least 32 random bytes recommended).
4. Deploy → New deployment → Web app:
   - Execute as: **Me**.
   - Who has access: **Anyone** (the endpoint authenticates POST bodies using the secret token).
5. Copy the `/exec` URL into GitHub Actions secret `GOOGLE_APPS_SCRIPT_URL` and the same token into `GOOGLE_APPS_SCRIPT_TOKEN`.
6. Run the repository's Apps Script live-storage workflow only after both secrets are configured.

The API creates `Persistence`, `ExecutionLeases`, `RunnerLease`, `MonitoredItems`, `AnalysisResults`, and `UWP_ERROR_DIAGNOSTICS` tabs on first use. Unhandled authenticated request exceptions are appended to `UWP_ERROR_DIAGNOSTICS` only while the request owns the project ScriptLock; fields are length-bounded and API tokens / spreadsheet IDs are redacted. Lock-acquisition failures are logged but are not written without the lock. ScriptLock serializes reads/writes and lease transitions within this Apps Script project. Do not deploy a second independent Apps Script project against the same spreadsheet: ScriptLock is scoped to a script project, not globally across projects.

## Actions

`ping`, `get`, `get_versioned`, `compare_and_set`, `set`, `delete`, `lease_start`, `lease_heartbeat`, `lease_check`, `lease_inspect`, `lease_release`.

`get_versioned` returns a value and revision. `compare_and_set` checks the expected revision and writes the new value while holding the project ScriptLock. `AppsScriptStorage.atomic_update()` uses this compare-and-set operation with bounded retries; `PersistentTaskManager` automatically uses the adapter's `atomic_update` method. Use this Apps Script adapter for shared multi-runner task storage. The direct Google Sheets API adapter only offers process-local locking and is not a distributed concurrency solution. Existing Persistence rows are upgraded with a `revision` column on first access.

All requests are JSON POST bodies with `token` and `action`. Lease start rejects a different owner while a lease is unexpired; heartbeat/check/release require the matching owner. `lease_inspect` returns authoritative active/expiry metadata for recovery without exposing the lease token.

## Global runner lease and monitoring data

The global lease is separate from per-task execution leases. `RunnerLease` stores a single platform-wide lease with owner, expiry, and a monotonically increasing fencing token. Apps Script's project-wide ScriptLock serializes acquire/heartbeat/check/release transitions. A runner must acquire this lease before initializing platform work, heartbeat while active, and release it during shutdown. If a process crashes, the lease becomes available after expiry; the next successful acquisition receives a higher fencing token. Use one Apps Script deployment for the shared spreadsheet because ScriptLock does not coordinate separate script projects.

`MonitoredItems` stores one JSON record per normalized source + source ID, including raw source fields, collection time, and processing status. Repeated items update the existing row rather than creating duplicates. `AnalysisResults` stores the associated analysis record separately. Keep stable source IDs (for example Reddit post ID and Hacker News item ID) and preserve the original source URL/content in each record. This storage API is the persistence foundation; it does not itself collect sources, run AI analysis, or launch successor GitHub workflows.

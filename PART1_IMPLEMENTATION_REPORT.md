# Part 1 Implementation Report — Phase A RCA-01

Date: 2026-11-29
Branch: `work/phase-a-rca-01-hybrid-leases`
Latest implementation follow-up: `ed9135dd788441d2c44079a8c0e3fc8501161fb1` (CAS delete/recreate regression test); CI verification pending.

## Implemented

- Added thread-safe, process-local in-memory storage and lease operations.
- Added separate task-storage and lease-storage injection to the runtime while preserving the legacy storage argument.
- Enforced lease acquisition before PENDING/RETRY tasks transition to RUNNING.
- Routed due retries through the ExecutionEngine lease path.
- Delegated orchestrator execution to the injected ExecutionEngine rather than bypassing lease enforcement.
- Added authoritative lease inspection for recovery.
- Added adapter-level atomic task updates and retry/lifecycle/recovery event updates.
- Added the Apps Script persistence backend, including revision-aware reads and compare-and-set updates serialized by the Apps Script project's ScriptLock.
- Updated AppsScriptStorage.atomic_update() to retry revision conflicts; PersistentTaskManager uses the adapter atomic-update method when available.
- Follow-up hardening: Apps Script deletes now retain a tombstone and increment the revision instead of removing the row, preventing stale compare-and-set writers from succeeding after delete/recreate (ABA). A regression test covers this sequence.
- Added/updated tests and documentation, including the live Apps Script concurrency workflow.

## GitHub Actions verification

Latest comprehensive CI run:
- Run: [46243911193](https://github.com/j88987358-droid/unified-workflow-platform/actions/runs/46243911193)
- Python test suite: **225 passed**.
- Apps Script backend Node tests: successful.
- Source-integrity checks: successful.
- Python compileall: successful.

Latest live Google Apps Script integration run:
- Run: [46243911165](https://github.com/j88987358-droid/unified-workflow-platform/actions/runs/46243911165)
- initialize: success.
- concurrent runner 1: success.
- concurrent runner 2: success.
- verify: success.
- cleanup: success.
- Verification output: `PASS: two independent GitHub runners preserved all 20 increments.`

This is a live integration test against the configured Apps Script Web App using two independent GitHub-hosted runners. It verifies the tested compare-and-set update path; it is not a general production load test.

## Follow-up concurrency hardening

- CAS delete now records a tombstone (`deleted` column) and increments the key revision. A subsequent CAS recreation must present that newer revision; stale snapshots are rejected.
- The regression test for delete/recreate ABA was added after the earlier 225-test and 20/20 live checks. Its new CI run is pending, so those earlier counts do not include this follow-up test.

## Important concurrency boundaries

- `GoogleSheetsStorage.atomic_update()` is process-local only. Do not use it as a distributed lock or multi-runner task-queue concurrency mechanism.
- For shared multi-runner task storage, use `AppsScriptStorage`: its `get_versioned` and `compare_and_set` operations are serialized by the Apps Script project's `ScriptLock`, with bounded revision-conflict retries.
- Apps Script `ScriptLock` is scoped to one Apps Script project. Multiple independent Apps Script projects pointing at the same spreadsheet are not mutually serialized.
- The live test validates 20 concurrent increments in the tested deployment. It does not establish production-scale throughput, uptime, or end-to-end worker/business workflow readiness.
- A deployment configured to execute as the owner and accessible to anyone must keep token authentication enabled; protect the token as a GitHub secret and never expose it in logs.

## Scope and repository safety

- All implementation and verification work described here is on `work/phase-a-rca-01-hybrid-leases`.
- No commit or merge to `main` was performed.
- This report documents implementation and the CI/live integration evidence above; it does not claim production deployment of the entire platform or completion of later project parts.

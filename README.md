Unified Workflow Platform

A mobile-first platform for building, managing, executing, and monitoring different types of workflows.

Vision

Build and control workflows directly from an Android mobile browser while execution happens on remote servers.

Core Modules

1. Unified Dashboard
2. Python Code Editor
3. Visual Workflow Builder
4. Architecture Designer
5. AI Agent Manager
6. Task Monitoring
7. Multiple Server Management
8. Logs and Error Monitoring

Technology Stack

- Frontend: React
- Architecture Designer: React Flow
- Backend: Python + FastAPI
- Automation: n8n
- Workflow Orchestration: Prefect
- Database: PostgreSQL
- Code Storage: GitHub

Architecture

Android Mobile
|
Unified Dashboard
|
Central Backend (FastAPI)
|
Task Controller
|
Worker Servers
|
Central Database

Development Principles

- Mobile-first development
- Modular architecture
- Open-source technologies
- Free infrastructure where possible
- Secure server communication
- Reliable task execution
- Centralized monitoring

Development Status

- Phase 0 repository audit and Git hygiene cleanup: Completed.
- Phase 0 workflow safety remediation: Pending; legacy workflows with repository write/commit/push behavior must not be run until reviewed and refactored.
- Phase 1 foundation implementation: In Progress.
- Production readiness: Not yet achieved; see the hybrid storage limitations below.

## Phase 0 audit notes

- Removed tracked Python bytecode caches; generated `.pyc` files are ignored by Git.
- Renamed the root ignore file to `.gitignore`.
- Removed the root duplicate of `.github/workflows/phase3b-plugin-loader.yml`.
- The legacy workflow set still contains repository write/commit/push behavior. In particular, `.github/workflows/setup.yml` explicitly checks out and pushes to `main`; do not dispatch it. Workflow refactoring and branch-safety enforcement remain pending.
- Dependency declarations were reviewed but not normalized: a lockfile and tested dependency matrix are still needed.


## Hybrid storage and execution lease notes

- Local development uses `InMemoryStorage` for task persistence and process-local leases.
- Production runtime uses one shared `AppsScriptStorage` adapter for persistent task state, task leases, the platform-wide Runner lease, and monitoring-record upserts.
- The Apps Script backend serializes its own requests with `LockService.getScriptLock()`; deploy one Apps Script project for the shared spreadsheet/lease namespace.
- `GoogleSheetsStorage.atomic_update()` serializes threads only within one Python process. It is not a distributed transaction across independent runners. The shared lease prevents duplicate execution of the same task, but it does not make the entire Google Sheets task collection safe for concurrent multi-runner writes. Do not claim full multi-runner persistence safety until a distributed transactional task-store adapter is added and verified.


## Runner lease and monitoring persistence

- `RunnerLease` is a global, expiring lease with a monotonic fencing token. Runtime startup must acquire it before initializing work; heartbeats keep it alive and shutdown releases it.
- `MonitoredItems` stores normalized source + source ID records, including raw post data, source URL, timestamps, and processing state. Repeated source IDs update the existing record rather than creating duplicates.
- `AnalysisResults` stores analysis separately from raw collected items. These adapters are persistence foundations only; collectors, analysis workers, 5–6 hour handoff, and automatic successor workflow still require implementation and verification.

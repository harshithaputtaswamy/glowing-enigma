# Call Status Webhook Service — Agent Guidelines & Architectural Contract

> **Universal Standing Brief**: This document defines the non-negotiable architectural rules, coding standards, and verification guardrails for any AI agent or engineer working in this repository. Treat this as an executable contract.

---

## 1. Quick Reference & Verification Commands

Before marking any task as complete, execute and pass the relevant checks:
- **Lint**: `ruff check .`
- **Format Check**: `ruff format --check .`
- **Unit Tests**: `pytest tests/unit`
- **All Tests**: `pytest`
- **Single Test**: `pytest tests/unit/test_state_machine.py -k test_name`
- **Database Migrations**: `alembic upgrade head`
- **Local Stack**: `docker compose up --build`

---

## 2. Architectural Boundaries & Layered Design

The service follows a strict **4-layer FastAPI architecture** plus a background worker entrypoint, with dependencies pointing strictly inward toward `domain/`:

```text
api/ (HTTP Transport & Validation) ──► services/ (Application Orchestration) ──► domain/ (Pure Business Core)
worker/ (Redis Stream Consumer)   ──►             │                                      ▲
                                                  ▼                                      │
                                            repositories/ (Postgres & Redis Adapters) ───┘
```

### Layer Invariants
1. **`app/domain/` (Pure Business Core)**:
   - Holds domain entities, status enums/ranks, the call state machine, metadata merge rules, domain exceptions, and repository protocols.
   - **Zero external imports**: Never import `fastapi`, `pydantic`, `sqlalchemy`, `asyncpg`, `redis`, `app.api`, `app.repositories`, or `app.worker`.
   - Pure calculation functions (state resolution, metadata merging) must perform **no I/O**, **no network calls**, and **no wall-clock lookups** (`datetime.now()`).
2. **`app/services/` (Application Services)**:
   - Orchestrates ingestion, event processing, and query flows, owning transaction boundaries.
   - Never write raw SQL or Redis commands here; delegate persistence and stream operations to repositories.
3. **`app/repositories/` (Data & Stream Adapters)**:
   - Encapsulates all PostgreSQL (SQLAlchemy/asyncpg) and Redis Streams access.
   - **Zero `SELECT *`**: Queries must specify explicit column lists or explicit ORM column projections.
   - ORM models must not leak outside `app/repositories/`; convert cleanly to/from domain entities.
   - Single-row queries return `None` when not found rather than raising transport errors; callers map `None` to domain exceptions (e.g., `CallNotFoundError`).
4. **`app/api/` (HTTP Transport)**:
   - Routers are thin wrappers: validate request schemas via Pydantic, invoke services via `Depends`, and map domain exceptions explicitly to HTTP status codes.
   - Never embed business rules, state machine logic, or SQL queries in route handlers.
5. **`app/worker/` (Stream Consumer)**:
   - Consumes webhook events from Redis Streams (`XREADGROUP`), delegates each event to the event-processing service, and calls `XACK` **only after** the database transaction commits.

---

## 3. Non-Negotiable Data & Concurrency Invariants

See [docs/decision_log.md](./docs/decision_log.md) for full architectural rationale. Never break these rules:

- **Atomic Deduplication & Immutable Events:** Deduplicate via `ON CONFLICT (event_id) DO NOTHING RETURNING id`; never `UPDATE` or `DELETE` committed `events` rows.
- **Single-Transaction Row Locking:** Lock `calls` via `SELECT ... FOR UPDATE` inside the same transaction as the `events` insert before projecting state from `events`.
- **Deterministic Ordering:** Fixed status rank (`initiated < ringing < in-progress < completed/failed`) always beats timestamps; break terminal ties by newer timestamp, then `failed > completed`; fold `events` in canonical order (`project_call_state`) so metadata merging is commutative across any arrival order.
- **At-Least-Once Ack & DLQ:** Never `XACK` before Postgres `COMMIT`; route messages exceeding 4 deliveries to `calls:events:dlq` before acknowledging.

---

## 4. Code Complexity & Implementation Guardrails

1. **Function Size**: Maximum **30 logical statements** per function. Split larger procedures into small, single-responsibility helper functions.
2. **Nesting Depth**: Maximum **3 levels of indentation**. Use guard clauses and early returns instead of nested `if/else` trees.
3. **Error Handling**:
   - Never swallow exceptions (`except Exception: pass` is forbidden).
   - Attach structured correlation context (`call_id`, `event_id`) when logging or raising errors.
   - Map domain exceptions explicitly at the API transport boundary (`CallNotFoundError` -> `404`, `PayloadTooLargeError` -> `413`, `QueueUnavailableError` / `StorageUnavailableError` -> `503`).
4. **Strict Payload Decoding**:
   - Configure all incoming Pydantic request models with `ConfigDict(extra="forbid")` so unknown fields fail with `422`.
   - Enforce max request body size limits at the HTTP middleware layer (`413 Payload Too Large`).
5. **Test Coverage**:
   - Every new module/function should ship with unit tests for pure logic and integration tests for persistence, deduplication, and ordering behavior.

---

## 5. Intentional Patterns (Do NOT Flag as Issues)

- **Async `202 Accepted` on `POST /webhooks/calls`**: The webhook endpoint intentionally validates and enqueues to Redis Streams without synchronously querying PostgreSQL; eventual consistency on immediate `GET` is expected.
- **Skipping status regression on late events**: When an older-rank event arrives after a newer-rank event, `events` still records it while `calls.status` remains at the higher rank.
- **Correlation IDs in logs/errors**: `call_id` and `event_id` are non-PII operational correlation keys and should be included in structured logs and error context.

---

## 6. Pre-Completion Checklist

Before concluding any change, verify:
- [ ] `ruff check .` and `ruff format --check .` pass with 0 warnings/errors.
- [ ] `pytest` passes with 0 failures and no skipped/relaxed assertions.
- [ ] `app/domain/` contains zero framework, database, or broker imports.
- [ ] Functions stay within 30 logical statements and 3 indentation levels.
- [ ] `events` deduplication, `SELECT ... FOR UPDATE` locking, and ack-after-commit invariants remain intact.

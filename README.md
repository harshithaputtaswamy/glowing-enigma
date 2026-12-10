# Call Status Webhook Service

An event-driven Python/FastAPI service that ingests telephony call status webhooks, handles duplicate and out-of-order deliveries deterministically, and exposes the current projected state of each call.

> **Status:** Scaffolding & architecture contract complete (Commit 1). Core domain, database migrations, API, worker, and Docker Compose setup are being built incrementally—see [docs/decision_log.md](docs/decision_log.md) for the full design log.

---

## Architecture Overview

```text
Telephony Webhook ──► FastAPI (POST /webhooks/calls) ──► Redis Streams (calls:events, AOF)
                             202 Accepted                            │
                                                                     ▼
Client Query      ──► FastAPI (GET /calls/{call_id}) ◄── PostgreSQL ◄── Background Worker
                                                      (events + calls)   (XREADGROUP + XAUTOCLAIM)
```

The codebase follows a **4-layer architecture** with dependencies pointing strictly inward toward pure domain logic (see [AGENTS.md](AGENTS.md)):
- `app/domain/` — Pure Python entities, status ranks, deterministic state machine, rank-aware metadata merge, and domain exceptions.
- `app/services/` — Application orchestration and database transaction boundaries.
- `app/repositories/` — PostgreSQL (`SQLAlchemy` async + `asyncpg`) and Redis Streams adapters.
- `app/api/` — Thin FastAPI routers, strict Pydantic v2 validation (`extra="forbid"`), body-size middleware, and explicit error mapping.
- `app/worker/` — Redis Streams consumer group worker with crash recovery and DLQ routing.

---

## Key Design Decisions

### 1. How Duplicates Are Handled
- Every incoming webhook is persisted to an append-only `events` audit table using an atomic upsert guard:
  `INSERT INTO events (...) ON CONFLICT (event_id) DO NOTHING RETURNING id`.
- If no row is returned, the `event_id` has already been processed; the worker short-circuits without mutating `calls` and acknowledges (`XACK`) the Redis Stream entry.
- `events` maintains a unique index on `event_id` and a non-unique index on `call_id` (allowing distinct events with the same `(call_id, status)` to remain auditable).

### 2. How Out-of-Order Events & Concurrency Are Handled
- **Fixed status precedence:** `initiated (1) < ringing (2) < in-progress (3) < completed / failed (4)`. Higher status rank always overrides lower rank regardless of provider timestamps (protecting against clock skew).
- **Terminal tie-breaking:** `completed` and `failed` share rank `4`. Between two terminal events, the newer `event_timestamp` wins; if timestamps are identical, `failed > completed` is used as a conservative fail-safe so ambiguous calls can be safely retried.
- **Rank-aware commutative metadata merging:** Inside the `FOR UPDATE` transaction, `calls` is projected deterministically from the call's recorded `events` sorted by `(rank, timestamp, failed > completed, event_id)`. Higher-precedence events always win conflicting metadata keys across any number of out-of-order arrivals (`E3 → E1 → E2` produces the exact same state as `E1 → E2 → E3`).
- **Single-transaction row locking:** For every non-duplicate event, the worker ensures the `calls` row exists (`ON CONFLICT (call_id) DO NOTHING`), locks it with `SELECT ... FROM calls WHERE call_id = :call_id FOR UPDATE`, and projects the latest state from `events` before committing—eliminating concurrent read-modify-write races.

### 3. Queue Durability & Worker Recovery
- Incoming webhooks are validated and pushed (`XADD`) to **Redis Streams** with AOF persistence enabled, decoupling HTTP acknowledgment (`202 Accepted`) from PostgreSQL latency or transient outages.
- Workers read via Consumer Groups (`XREADGROUP`), call `XACK` **only after** PostgreSQL commits, reclaim idle/crashed messages via `XAUTOCLAIM` + `XPENDING`, and route poison-pill messages exceeding **4 total deliveries** (1 initial + 3 retries) to `calls:events:dlq`.

---

## Known Gaps & What We'd Do With More Time

### Known Gaps
- **Eventual consistency on `GET`:** Because `POST /webhooks/calls` returns `202 Accepted` after enqueueing to Redis Streams, a `GET /calls/{call_id}` issued immediately within the same millisecond may observe a brief propagation delay until the worker commits.
- **No webhook authentication:** Incoming webhook requests are not yet verified with provider HMAC signatures.

### What We'd Do With More Time
1. **Webhook signature verification & provider adapters:** Verify per-provider HMAC signatures (e.g., Twilio/Plivo) before enqueueing and normalize provider-specific payloads into the internal domain schema.
2. **DLQ replay & observability:** Add a CLI/admin tool to inspect and replay `calls:events:dlq` entries, plus Prometheus metrics (queue lag, DLQ count, DB lock wait time) and OpenTelemetry tracing.
3. **Scaling & retention:** Partition the append-only `events` table by time, enable Redis Stream trimming (`MAXLEN ~`), and horizontally scale stateless worker replicas.

---

## Local Development & Verification

### Current Setup (Unit Tests & Linting)
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

ruff check .
ruff format --check .
pytest -v
```

*(Single-command containerized stack `docker compose up --build` and end-to-end API/worker usage examples will be added as the remaining commits land.)*

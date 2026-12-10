# Decision Log — Call Status Webhook Service

> **Status:** Design Locked (Ready for Implementation Plan — no code written yet)  
> **Assignment Constraints:** Python, FastAPI, PostgreSQL | Local single-command startup | Deduplication + Out-of-order handling + Tests

---

## 1. Architectural Context & Trade-Offs

### Broker Choice (Redis Streams vs. Kafka vs. SQS)
- **Redis Streams (Chosen):** Lightweight single-binary footprint for single-command local Docker Compose, persistent AOF durability (`appendonly yes`), and built-in Consumer Groups (`XREADGROUP`, `XAUTOCLAIM`, `XPENDING`) for at-least-once delivery and crash recovery.
- **Kafka / LocalStack SQS (Not Chosen):** Kafka introduces heavier multi-component/broker startup overhead for a focused single-service setup; LocalStack SQS adds AWS emulation indirection with no functional advantage over native Redis Streams locally.

### FastAPI Architecture Standards
- **4-layer FastAPI structure:** `api/` (routes + Pydantic schemas + HTTP error mapping) → `services/` (use-case orchestration + transaction boundaries) → `domain/` (pure Python entities, state machine, domain errors) → `repositories/` (async PostgreSQL / Redis access), plus a `worker/` entrypoint.
- **Code Quality Guardrails:** Max ~30 statements/function, max 3 indentation levels with early returns, strict JSON decoding (`ConfigDict(extra="forbid")` + body size limit), explicit domain-to-HTTP error mapping, and zero swallowed exceptions.

---

## 2. Locked Decisions

| ID | Topic | Decision | Rationale |
|----|-------|----------|-----------|
| D-00 | Core Stack | Python + FastAPI + PostgreSQL | Required by assignment brief. |
| D-01 | Packaging & Runtime | Single `docker-compose.yml` for local startup | Satisfies "one command to start the service locally" (`docker compose up`). |
| D-02 | Ingestion & Consistency Pattern | **Redis Streams (with AOF persistence)** + background worker; pure async (`202 Accepted` on `POST`, Postgres-only read on `GET`, documented eventual consistency, polling in E2E tests) | Lightweight local footprint with AOF durability and consumer-group recovery; keeps `POST` decoupled from Postgres latency/downtime and avoids duplicating state-machine logic on `GET`. |
| D-03 | Storage & Concurrency Pattern | Two tables (`events` + `calls`) inside **one DB transaction**:<br>1. `INSERT events ... ON CONFLICT (event_id) DO NOTHING RETURNING id`<br>2. `INSERT calls ... ON CONFLICT (call_id) DO NOTHING`<br>3. `SELECT ... FROM calls WHERE call_id = :id FOR UPDATE`<br>4. Query `events` for `call_id` and deterministically fold via `project_call_state` → `UPDATE calls` | Atomic deduplication, deadlock-free single-row locking, and exact projection from immutable `events` across any number of concurrent out-of-order arrivals. |
| D-04 | State Machine & Metadata | - Fixed rank (`initiated < ringing < in-progress < completed/failed`)<br>- Terminal tie-breaking: **Equal rank (4) + newer `timestamp` wins**; if timestamps are identical, **`failed > completed`**<br>- **Canonical event folding (`project_call_state`):** events for a `call_id` are sorted by `(rank, utc_timestamp, failed > completed, event_id)` and folded left-to-right so higher-rank events always overwrite conflicting metadata keys | Guarantees **100% commutativity** across 3+ out-of-order events; conservative `failed > completed` fallback ensures ambiguous calls can be safely retried. |
| D-05 | Testing Approach | Start with core unit + integration tests (deduplication, ordering, state machine), expand as needed | Focuses first on high-signal coverage of deduplication, ordering, and state transitions before expanding. |
| D-06 | Code Architecture | 4-layer FastAPI layout (`api`, `services`, `domain`, `repositories`, `worker`) + strict code quality guardrails | Idiomatic FastAPI clean architecture with clear separation of concerns and low complexity. |
| D-07 | Database Schema & Migrations | - **Alembic** migrations run automatically before API/worker start<br>- **`events`**: `BIGSERIAL` internal PK (never exposed in API), `event_id` (`TEXT UNIQUE NOT NULL`), append-only audit log (allows multiple events with same `(call_id, status)`; non-unique index on `call_id`)<br>- **`calls`**: current projected state per `call_id` (PK) | `BIGSERIAL` gives compact sequential B-tree inserts without leaking enumerable IDs externally; Alembic ensures reproducible schema evolution. |
| D-08 | API Contract & Validation | - `POST /webhooks/calls` → `202 Accepted` (`{"accepted": true, "event_id": "..."}`)<br>- `GET /calls/{call_id}` → `200 OK` (status, `last_event_timestamp`, `metadata`, `updated_at`) or `404 Not Found`<br>- `GET /health` → `200 OK` (Postgres + Redis check) or `503 Service Unavailable`<br>- Strict Pydantic `extra="forbid"` (`422`) + max request body size (`413`) | Clear async contract, strict payload validation, and clean error mapping; webhook signature auth noted under "with more time". |
| D-09 | Worker Resilience & DLQ | - Idempotent `XGROUP CREATE ... MKSTREAM` (ignore `BUSYGROUP`)<br>- `XREADGROUP ... >` for new messages + `XACK` only after Postgres `COMMIT`<br>- Single unified retry/crash-recovery loop via `XAUTOCLAIM` + `XPENDING` delivery-count check<br>- **1 initial attempt + 3 retries = 4 total deliveries**; on delivery > 4, move poison pills to `calls:events:dlq` + `XACK` original | Handles both transient DB errors and hard worker crashes through one code path without infinite poison-pill loops. |
| D-10 | Runtime, Tooling & Layout | - Base image: **`python:3.13-slim`** (mature prebuilt C/Rust binary wheels for `asyncpg` and `pydantic-core` without needing compilers in slim Docker images)<br>- Tooling: `uv`, `pyproject.toml`, `ruff`, `pytest`, `pytest-asyncio`, `httpx`<br>- Layout: `app/{core,domain,repositories,services,api,worker}`, `alembic/`, `tests/{unit,integration}/`, `Dockerfile`, `docker-compose.yml` | Fast, reproducible Docker builds with modern Python tooling and clean 4-layer separation. |

---

## 3. Deferred ("What We'd Do With More Time" — For README)

- Webhook HMAC signature verification & per-provider adapter normalization
- DLQ replay CLI / admin endpoint & Prometheus metrics / OpenTelemetry tracing
- Horizontal worker autoscaling & Redis Stream trimming (`MAXLEN ~`)
- Partitioning the append-only `events` table by time for large-scale retention

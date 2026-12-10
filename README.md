# Call Status Webhook Service

An event-driven Python/FastAPI service that ingests telephony call status webhooks, handles duplicate and out-of-order deliveries deterministically, and exposes the current projected state of each call.

See [docs/decision_log.md](docs/decision_log.md) for the full architectural decision log and [AGENTS.md](AGENTS.md) for engineering invariants.

---

## Quick Start (One Command)

Prerequisites: Docker and Docker Compose (`docker compose` v2 or `docker-compose` v1).

Start PostgreSQL, Redis (with AOF persistence), Alembic migrations, the FastAPI server, and the background worker:

```bash
docker compose up --build
```

*(If your environment uses Compose v1, run `docker-compose up --build`. Run detached with `-d`.)*

What this starts:
1. **`postgres`** (`postgres:16-alpine` on port `5432`, override via `POSTGRES_PORT`)
2. **`redis`** (`redis:7-alpine` with `--appendonly yes --appendfsync everysec` on port `6379`, override via `REDIS_PORT`)
3. **`migrate`** (one-shot `alembic upgrade head`, exits `0` once tables and indexes are ready)
4. **`api`** (FastAPI/Uvicorn on `http://localhost:8000`, override via `API_PORT`)
5. **`worker`** (`python -m app.worker.main` consuming `calls:events`)

Verify the service is healthy:
```bash
curl http://localhost:8000/health
# {"status":"ok","postgres":"ok","redis":"ok"}
```

Stop the stack when finished:
```bash
docker compose down        # add -v to also clear Postgres and Redis volumes
```

---

## Manual Verification Walkthrough (Duplicates & Out-of-Order Events)

With `docker compose up --build -d` running, test out-of-order delivery, duplicate suppression, and commutative metadata merging:

```bash
# 1. Deliver "completed" FIRST (out of order)
curl -X POST http://localhost:8000/webhooks/calls \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt_3","call_id":"call_demo","status":"completed","timestamp":"2024-01-15T10:32:00Z","metadata":{"done":true}}'

# 2. Deliver "ringing" and "in-progress" AFTER "completed" (both share metadata key "k")
curl -X POST http://localhost:8000/webhooks/calls \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt_1","call_id":"call_demo","status":"ringing","timestamp":"2024-01-15T10:30:00Z","metadata":{"k":"from_ringing"}}'

curl -X POST http://localhost:8000/webhooks/calls \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt_2","call_id":"call_demo","status":"in-progress","timestamp":"2024-01-15T10:31:00Z","metadata":{"k":"from_in_progress"}}'

# 3. Deliver a duplicate of evt_2
curl -X POST http://localhost:8000/webhooks/calls \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt_2","call_id":"call_demo","status":"in-progress","timestamp":"2024-01-15T10:31:00Z","metadata":{"k":"from_in_progress"}}'

# 4. Query the projected call state
curl http://localhost:8000/calls/call_demo
```

Expected response from `GET /calls/call_demo` (`200 OK`):
```json
{
  "call_id": "call_demo",
  "status": "completed",
  "last_event_id": "evt_3",
  "last_event_timestamp": "2024-01-15T10:32:00Z",
  "metadata": {
    "k": "from_in_progress",
    "done": true
  },
  "created_at": "...",
  "updated_at": "..."
}
```
- `status` stays `"completed"` (higher rank beats late `ringing` / `in-progress`).
- `metadata.k` resolves to `"from_in_progress"` (rank 3 beats rank 2 even though both arrived after `completed`).
- `evt_2` is stored only once in the `events` table.

### Other API Endpoints & Validation Checks
- **Interactive API Docs:** `http://localhost:8000/docs`
- **Unknown call (`404`):** `curl -i http://localhost:8000/calls/nonexistent`
- **Strict payload validation (`422`):** Unknown fields (e.g., `"extra": 1`), invalid `status` values, or timestamps without timezone offsets are rejected with `422 Unprocessable Content`.
- **Payload size limit (`413`):** Requests larger than `MAX_REQUEST_BODY_BYTES` (default 64 KB) return `413 Payload Too Large`.

---

## Running Tests & Linting

### Option A: Full Test Suite (Unit + Live Postgres/Redis Integration) in Docker
Runs all 52 tests cleanly on the Compose network without needing local Python, PostgreSQL, or Redis installed on your host (also avoids host port conflicts):

```bash
# 1. Ensure postgres, redis, and migrations are up (and stop api/worker so worker doesn't race test runner)
docker compose up -d postgres redis
docker compose run --rm migrate
docker compose stop api worker

# 2. Build the test target and run all unit + integration tests
docker build --target test -t call-status-test .
docker run --rm --network glowing-enigma_default \
  -e DATABASE_URL=postgresql+asyncpg://postgres:postgres@postgres:5432/calls_db \
  -e REDIS_URL=redis://redis:6379/0 \
  call-status-test

# 3. Clean up
docker compose down
```

### Option B: Unit Tests & Linting Locally (No Docker Needed)
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

ruff check .
ruff format --check .
pytest tests/unit -v
```
*(To also run `pytest tests/integration` directly on your host, ensure PostgreSQL (`calls_db`) and Redis are reachable at `DATABASE_URL` and `REDIS_URL` from `.env.example` and `alembic upgrade head` has been applied.)*

---

## Architecture Overview

```text
Telephony Webhook ──► FastAPI (POST /webhooks/calls) ──► Redis Streams (calls:events, AOF)
                             202 Accepted                            │
                                                                     ▼
Client Query      ──► FastAPI (GET /calls/{call_id}) ◄── PostgreSQL ◄── Background Worker
                                                      (events + calls)   (XREADGROUP + XAUTOCLAIM)
```

The codebase follows a **4-layer architecture** with dependencies pointing strictly inward toward pure domain logic:
- `app/domain/` — Pure Python entities, status ranks, deterministic state machine (`resolve_next_state` & `project_call_state`), protocols, and domain exceptions (zero framework/DB imports).
- `app/services/` — Application orchestration and database transaction boundaries (`WebhookService`, `CallQueryService`, `EventProcessorService`).
- `app/repositories/` — PostgreSQL (`SQLAlchemy` async + `asyncpg`) and Redis Streams adapters.
- `app/api/` — Thin FastAPI routers, strict Pydantic v2 validation (`extra="forbid"`), body-size middleware, and explicit error mapping.
- `app/worker/` — Redis Streams consumer group worker with `XAUTOCLAIM` crash recovery and DLQ routing.

---

## Key Design Decisions

### 1. How Duplicates Are Handled
- Every incoming webhook is persisted to an append-only `events` audit table using an atomic upsert guard:
  `INSERT INTO events (...) ON CONFLICT (event_id) DO NOTHING RETURNING id`.
- If no row is returned, the `event_id` has already been processed; the worker short-circuits without mutating `calls` and acknowledges (`XACK`) the Redis Stream entry.
- `events` maintains a unique index on `event_id` and a composite index on `(call_id, event_timestamp)` (allowing distinct events with the same `(call_id, status)` to remain auditable).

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
1. **Separate ingestion, query, and worker services:** Split `POST /webhooks/calls` into its own standalone ingestion service (talking only to Redis Streams with zero PostgreSQL pool dependency) separate from the query API and worker—allowing independent scaling and full fault isolation even if PostgreSQL saturates or worker replicas crash.
2. **Webhook signature verification & provider adapters:** Verify per-provider HMAC signatures (e.g., Twilio/Plivo) before enqueueing and normalize provider-specific payloads into the internal domain schema.
3. **DLQ replay & observability:** Add a CLI/admin tool to inspect and replay `calls:events:dlq` entries, plus Prometheus metrics (queue lag, DLQ count, DB lock wait time) and OpenTelemetry tracing.
4. **Scaling & retention:** Partition the append-only `events` table by time, enable Redis Stream trimming (`MAXLEN ~`), and horizontally scale stateless worker replicas with unique consumer names.

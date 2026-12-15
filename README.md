# Resilient Warehouse Material Flow Engine

A FastAPI + PostgreSQL backend for receiving, picking, and moving batch-tracked warehouse stock. Every mutation is an idempotent database transaction, stock can never become negative, committed movements are append-only, and successful commits are published to clients over Server-Sent Events (SSE).

Implementation documentation:

- [`DESIGN.md`](DESIGN.md) — approved design and concurrency model
- [`ASSUMPTIONS.md`](ASSUMPTIONS.md) — approved assumptions and open questions
- [`DECISIONS.md`](DECISIONS.md) — implementation status, ADRs, and review notes
- [`PROMPTS.md`](PROMPTS.md) — chronological prompt record

## Implemented endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/inventory/receive` | Receive stock into a bin |
| `POST` | `/inventory/pick` | Pick stock from a bin |
| `POST` | `/inventory/move` | Move stock between two bins atomically |
| `GET` | `/inventory/{bin}` | Current balances for one bin |
| `GET` | `/transactions/{bin}` | Immutable transaction history affecting a bin |
| `GET` | `/stream/inventory` | SSE snapshot and live inventory updates |
| `GET` | `/health` | Liveness check (not in OpenAPI docs) |

Interactive OpenAPI docs are available at `/docs` and `/redoc`.

## Guarantees

- **No negative stock.** Debits are a single conditional `UPDATE ... WHERE quantity >= requested`, and the database has `CHECK (quantity >= 0)`.
- **One batch per non-empty bin.** Bin rows are locked before occupancy is checked; a partial unique index on `inventory_balances (bin_id) WHERE quantity > 0` is the database-level backstop.
- **Atomic transactions.** Header claim, balance changes, movement rows, stored response, and the outbox event commit together or roll back together.
- **Idempotency with a UNIQUE constraint.** `transactions.transaction_id` is the client-generated primary key. Simultaneous duplicates wait on the unique index and replay the winner's stored result; a different payload under the same ID returns `409`.
- **Deadlock-resistant writes.** All involved bins are locked in a canonical order. Moves lock both bins before debiting the source and crediting the destination.
- **Immutable ledger.** Movement and event rows reject `UPDATE`/`DELETE` through database triggers; committed transaction fields cannot be changed. Only the initially `NULL` result field is filled once before commit.
- **Audit metadata.** Each transaction stores `operator`, optional `device_id`, optional client `occurred_at`, and server `recorded_at`.
- **SSE after commit.** An insert trigger calls `pg_notify`; PostgreSQL delivers notifications only after a successful commit. Rolled-back and replayed requests publish nothing.

## Technology stack

- Python 3.11
- FastAPI 0.116 + Uvicorn
- PostgreSQL 16
- SQLAlchemy 2.0 (synchronous ORM/Core) with `psycopg2`
- Pydantic 2 / pydantic-settings
- Server-Sent Events via PostgreSQL `LISTEN/NOTIFY` and a dedicated listener thread per API worker
- Pytest + HTTPX integration tests against real PostgreSQL and a live Uvicorn server

## Project layout

```text
app/
  main.py                  FastAPI app factory, lifespan, exception handlers
  config.py                Environment-backed settings
  db.py                    Engine, sessions, schema/bootstrap DDL
  models.py                SQLAlchemy models and constraints
  schemas.py               Pydantic request/response schemas
  errors.py                Domain error type
  utils.py                 UTC/time helpers
  api/
    inventory.py           Receive, pick, move, GET inventory
    transactions.py        GET transaction history
    stream.py              SSE endpoint
  services/
    idempotency.py         Transaction claim, replay, retry, retry-safe commit
    inventory.py           Locking, occupancy rules, balance mutations, ledger writes
    queries.py             Inventory snapshot, history read models
  realtime/
    bus.py                 In-process subscriber fan-out and backpressure
    listener.py            Dedicated PostgreSQL LISTEN connection
    filters.py             SSE subscription filters
tests/                     Pytest integration, concurrency, ledger, and SSE tests
Dockerfile
docker-compose.yml
requirements.txt
requirements-dev.txt
```

## Quick start

### Option A: Docker Compose

Create a local `.env` from `.env.example` and set at least `POSTGRES_PASSWORD`. Use a URL-safe password (letters and digits are simplest) because Compose embeds it in `DATABASE_URL`; otherwise percent-encode it in a custom `DATABASE_URL`.

```bash
cp .env.example .env
# edit .env: set POSTGRES_PASSWORD (and optionally POSTGRES_USER / POSTGRES_DB)
docker compose up --build
```

The API listens on `http://localhost:8000`. PostgreSQL is published on `127.0.0.1:5432`. The API creates its tables and triggers on startup if they do not exist.

### Option B: Local Python

1. Start PostgreSQL 16 (or use `docker compose up -d db`).
2. Create a virtual environment and install dependencies:

   ```bash
   python -m venv .venv
   # Windows PowerShell: .venv\Scripts\Activate.ps1
   source .venv/bin/activate
   pip install -r requirements-dev.txt
   ```

3. Provide `DATABASE_URL` through the environment or an untracked `.env` file:

   ```bash
   export DATABASE_URL='postgresql+psycopg2://USER:PASSWORD@localhost:5432/warehouse'
   uvicorn app.main:app --reload
   ```

No credentials are stored in source code. `.env` and `.env.*` are git-ignored; only an empty `.env.example` template is tracked.

## Configuration

All settings are environment variables (an optional local `.env` is also read). Variable names are case-insensitive.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `DATABASE_URL` | yes | — | SQLAlchemy PostgreSQL URL, e.g. `postgresql+psycopg2://USER:PASSWORD@HOST:5432/DATABASE` |
| `DEFAULT_WAREHOUSE` | no | `MAIN` | Warehouse code used when `warehouse` is omitted from a receive request |
| `DB_ECHO` | no | `false` | Log SQL statements |
| `DB_POOL_SIZE` | no | `10` | SQLAlchemy connection pool size |
| `DB_MAX_OVERFLOW` | no | `20` | Extra pooled connections beyond pool size |
| `DB_POOL_TIMEOUT_SECONDS` | no | `30` | Seconds to wait for a pooled connection |
| `MAX_TRANSACTION_RETRIES` | no | `5` | Attempts for deadlock/serialization retries |
| `RETRY_BACKOFF_SECONDS` | no | `0.05` | Base backoff for retries (capped, jittered) |
| `SSE_HEARTBEAT_SECONDS` | no | `15` | Idle interval between SSE keepalive comments |
| `SSE_QUEUE_SIZE` | no | `100` | Per-subscriber event queue bound; overflow disconnects the client |
| `SSE_READY_TIMEOUT_SECONDS` | no | `5` | How long an SSE connection waits for the database listener |
| `LISTENER_POLL_SECONDS` | no | `0.5` | PostgreSQL socket poll interval |
| `LISTENER_RECONNECT_MIN_SECONDS` | no | `0.5` | Initial listener reconnect delay |
| `LISTENER_RECONNECT_MAX_SECONDS` | no | `10` | Maximum listener reconnect delay |

## API

Base JSON shape, validation, and errors:

- Request bodies are JSON with `Content-Type: application/json`; unknown fields are rejected.
- Identifier fields (`bin`, `sku`, `batch`, `warehouse`) are 1–64 characters matching `^[A-Za-z0-9][A-Za-z0-9._-]*$`. Leading/trailing whitespace is trimmed.
- `quantity` is a strict JSON integer from `1` to `1,000,000,000,000` (no strings, floats, booleans, or negatives).
- `operator` is required, 1–128 characters, and cannot contain control characters.
- `occurred_at` is optional and must be timezone-aware ISO-8601. It is stored for audit only; server commit time is authoritative.
- Errors always use:

```json
{
  "error": {
    "code": "INSUFFICIENT_STOCK",
    "message": "Insufficient stock in bin 'A-01' for SKU 'SKU-1001' batch 'LOT-2026-001': requested 50, available 40.",
    "details": {
      "bin": "A-01",
      "sku": "SKU-1001",
      "batch": "LOT-2026-001",
      "requested": 50,
      "available": 40
    }
  }
}
```

| Status | Codes / when |
|---|---|
| `201` | Transaction committed, or an idempotent replay of a committed transaction. Replays carry `Idempotent-Replayed: true`. |
| `404` | `BIN_NOT_FOUND`, `SKU_NOT_FOUND`, `BATCH_NOT_FOUND` (including a batch code that exists only under another SKU). |
| `409` | `INSUFFICIENT_STOCK`, `BIN_OCCUPIED`, `IDEMPOTENCY_KEY_REUSED`, `BIN_WAREHOUSE_MISMATCH`. |
| `422` | `VALIDATION_ERROR`, `CROSS_WAREHOUSE_MOVE_NOT_SUPPORTED`; same-bin moves are rejected by schema validation. |
| `503` | `CONCURRENCY_RETRY_EXHAUSTED`, `STREAM_UNAVAILABLE`, `SNAPSHOT_UNAVAILABLE`. |
| `405` / `404` | `METHOD_NOT_ALLOWED` / `NOT_FOUND` for unknown routes. |
| `500` | `INTERNAL_ERROR` for unexpected failures; internal details are not returned. |

### Common transaction fields

Every mutation body includes:

| Field | Type | Required | Notes |
|---|---|---|---|
| `transaction_id` | UUID string | yes | Client-generated idempotency key; reuse only for an identical retry |
| `operator` | string | yes | Operator name or identifier |
| `device_id` | string | no | Optional device identifier, max 64 chars |
| `occurred_at` | ISO-8601 datetime with offset | no | Original event time; audit only |

A committed response has this shape:

```json
{
  "transaction_id": "11111111-1111-4111-8111-111111111111",
  "kind": "RECEIVE",
  "status": "committed",
  "operator": "alice",
  "device_id": "scanner-7",
  "occurred_at": "2026-01-02T03:04:05Z",
  "recorded_at": "2026-12-15T10:11:13.628929Z",
  "balances": [
    {
      "warehouse": "MAIN",
      "bin": "A-01",
      "sku": "SKU-1001",
      "batch": "LOT-2026-001",
      "quantity": 40,
      "version": 1,
      "updated_at": "2026-12-15T10:11:13.628929Z"
    }
  ]
}
```

All timestamps are UTC and serialized with a `Z` suffix. `version` starts at `1` on the first balance row for a `(bin, batch)` and increments each time a transaction touches that balance. A `MOVE` response lists the source balance first and the destination balance second.

### `POST /inventory/receive`

Adds stock to `bin` for `sku` + `batch`.

```bash
curl -sS -X POST "$BASE_URL/inventory/receive" \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "11111111-1111-4111-8111-111111111111",
    "operator": "alice",
    "bin": "A-01",
    "sku": "SKU-1001",
    "batch": "LOT-2026-001",
    "quantity": 40
  }'
```

Additional fields: `warehouse` (optional; defaults to `DEFAULT_WAREHOUSE`).

- First use of a warehouse, bin, SKU, or batch creates that reference row automatically.
- If the bin already has positive stock for a different SKU/batch, the request fails with `409 BIN_OCCUPIED`.
- Re-receiving the same SKU/batch into the same bin accumulates quantity.
- If the bin code already belongs to a different warehouse, the request fails with `409 BIN_WAREHOUSE_MISMATCH`; bins are never reassigned.

### `POST /inventory/pick`

Removes stock immediately; there is no reservation or replace-by-other-batch behavior.

```bash
curl -sS -X POST "$BASE_URL/inventory/pick" \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "22222222-2222-4222-8222-222222222222",
    "operator": "bob",
    "bin": "A-01",
    "sku": "SKU-1001",
    "batch": "LOT-2026-001",
    "quantity": 12
  }'
```

Fields are the common transaction fields plus `bin`, `sku`, `batch`, `quantity`. The bin, SKU, and batch must exist for that SKU. Insufficient stock returns `409 INSUFFICIENT_STOCK` and leaves balances/version unchanged. A depleted row remains visible with `quantity: 0`.

### `POST /inventory/move`

Moves the same SKU and batch between two bins in one transaction.

```bash
curl -sS -X POST "$BASE_URL/inventory/move" \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "33333333-3333-4333-8333-333333333333",
    "operator": "carol",
    "from_bin": "A-01",
    "to_bin": "B-02",
    "sku": "SKU-1001",
    "batch": "LOT-2026-001",
    "quantity": 10
  }'
```

- The source bin must hold enough of that exact SKU + batch.
- The destination must be empty (no positive stock of another batch) or already hold the same SKU + batch.
- If `to_bin` does not exist, it is created as an empty bin in the source bin's warehouse. If the transaction later fails, that creation is rolled back too.
- Same-bin moves return `422`. Moves to an existing bin in another warehouse return `422 CROSS_WAREHOUSE_MOVE_NOT_SUPPORTED`.
- Source debit and destination credit are one atomic transaction; if either side fails, neither balance, version, ledger entry, nor event changes.

### `GET /inventory/{bin}`

```bash
curl -sS "$BASE_URL/inventory/A-01"
```

```json
{
  "warehouse": "MAIN",
  "bin": "A-01",
  "items": [
    {
      "sku": "SKU-1001",
      "batch": "LOT-2026-001",
      "quantity": 28,
      "version": 3,
      "updated_at": "2026-12-15T10:12:01.000000Z"
    }
  ],
  "total_quantity": 28
}
```

`items` includes all balance rows for the bin, including depleted (`quantity: 0`) lots from earlier batches. Because a non-empty bin has at most one positive row, at most one item has positive quantity. Unknown bin codes return `404 BIN_NOT_FOUND`.

### `GET /transactions/{bin}`

Returns transactions affecting the bin, newest first. Query parameters:

- `limit`: page size, 1–100, default `20`.
- `before_seq`: return transactions with `seq` strictly below this cursor.

```bash
curl -sS "$BASE_URL/transactions/A-01?limit=20"
curl -sS "$BASE_URL/transactions/A-01?limit=20&before_seq=42"
```

```json
{
  "bin": "A-01",
  "transactions": [
    {
      "seq": 43,
      "transaction_id": "33333333-3333-4333-8333-333333333333",
      "kind": "MOVE",
      "operator": "carol",
      "device_id": null,
      "occurred_at": null,
      "recorded_at": "2026-12-15T10:12:01.000000Z",
      "lines": [
        {
          "line_no": 1,
          "sku": "SKU-1001",
          "batch": "LOT-2026-001",
          "quantity": 10,
          "from_bin": "A-01",
          "to_bin": "B-02"
        }
      ]
    }
  ],
  "next_cursor": null
}
```

A transaction appears if any of its movement legs touches the requested bin. Its `lines` show the full movement (including the counterpart bin for a move). To fetch the next page, pass `next_cursor` as `before_seq`; `null` means there are no more results. Rejected attempts and idempotent replays are not ledgered, so they do not appear in transaction history; rejected requests are reported through the error envelope described above.

### `GET /stream/inventory` (SSE)

Optional exact-match query filters: `warehouse`, `bin`, `sku`, `batch`.

```bash
curl -N "$BASE_URL/stream/inventory?bin=A-01"
```

The server sends `text/event-stream` with:

1. **`event: snapshot`** immediately after the subscription is registered. Data:

   ```json
   {
     "type": "snapshot",
     "generated_at": "2026-12-15T10:15:00.000000Z",
     "balances": [
       {
         "warehouse": "MAIN",
         "bin": "A-01",
         "sku": "SKU-1001",
         "batch": "LOT-2026-001",
         "quantity": 28,
         "version": 3,
         "updated_at": "2026-12-15T10:12:01.000000Z"
       }
     ]
   }
   ```

2. **`event: inventory`** after each committed transaction touching the subscription filter. `id` is the event UUID, and the data is:

   ```json
   {
     "type": "inventory",
     "event_id": "44444444-4444-4444-8444-444444444444",
     "transaction_id": "55555555-5555-4555-8555-555555555555",
     "kind": "MOVE",
     "operator": "carol",
     "recorded_at": "2026-12-15T10:16:00.000000Z",
     "balances": [
       {
         "warehouse": "MAIN",
         "bin": "A-01",
         "sku": "SKU-1001",
         "batch": "LOT-2026-001",
         "quantity": 18,
         "version": 4,
         "updated_at": "2026-12-15T10:16:00.000000Z"
       }
     ]
   }
   ```

   A move event includes both balance legs before subscription filtering; a filtered stream returns only the matching balance(s). If no balance matches, no SSE event is sent.

3. **Heartbeat comment lines** (`: keepalive`) after `SSE_HEARTBEAT_SECONDS` without an event.

Client contract:

- Apply a balance only when its `version` is greater than the locally known version for that `(bin, batch)`. Ignore duplicate or older versions.
- On reconnect, replace local state with the new `snapshot`; event IDs are not replay cursors.
- If a balance version jumps or an event is malformed, fetch `GET /inventory/{bin}` (or reconnect) for a fresh snapshot.
- Delivery is at-least-once and self-healing across reconnect, slow-consumer disconnect, and listener loss. A client whose bounded queue fills is disconnected instead of blocking writers. No database connection or lock is held by an SSE client.
- If the event listener is not connected, the endpoint returns `503 STREAM_UNAVAILABLE` with the standard JSON error envelope.

## Idempotency and retries

- Every mutation requires a client-generated `transaction_id` UUID. Use a new UUID per logical operation.
- The transaction header is claimed first with `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`.
- **Same ID + same canonical body:** the original `201` body is replayed with `Idempotent-Replayed: true`; no balance, ledger, version, or event changes.
- **Same ID + different body:** `409 IDEMPOTENCY_KEY_REUSED`; nothing is changed. This includes changing the quantity, operator, bin, batch, or operation type. Create a new UUID for a changed request.
- **Simultaneous duplicates:** the unique primary key makes later inserts wait for the first transaction. If the first commits, they replay its stored result; if it rolls back, one of them proceeds normally.
- **Ambiguous network errors:** retry with the same complete body and ID. A retry either replays the committed result or executes once.
- Failed attempts (for example `409 INSUFFICIENT_STOCK` or `404 BIN_NOT_FOUND`) roll back their header, so retrying the same ID later is allowed if the underlying state has changed.
- Records are retained with the ledger; there is no idempotency TTL.

Request fingerprints are SHA-256 over canonical `{kind, body}` JSON. Retries must repeat the same field values. The server compares stored response bodies and does not include a `replayed` flag in the body.

### Offline clients

There is no separate offline endpoint. A client that loses connectivity buffers each operation with its own `transaction_id`, optional `device_id`, and optional `occurred_at`, then replays it when connected:

- Retries use the **same** `transaction_id` and complete body, so a request that already committed is replayed rather than applied twice.
- The server validates every queued operation against committed stock when it arrives. No stock is reserved while a device is offline.
- A stale offline pick or move is rejected with `409 INSUFFICIENT_STOCK` (or `409 BIN_OCCUPIED` for an occupied destination) and has no side effects. The server does not silently substitute another batch.
- A rejected operation leaves no idempotency header, so the client may retry the same ID later after stock or occupancy changes. If the client wants to resolve the conflict differently, it starts a new operation with a new UUID.
- `occurred_at` is audit metadata only. History is ordered by server commit (`seq`); an older offline operation that commits later appears as the newest entry.

## Implementation notes and deviations

These points refine the approved design where the follow-up requirements or required-only route list demanded a concrete choice:

- **Single-batch bins:** the approved design keyed stock by `(bin_id, batch_id)` without forbidding two batches in one bin. Requirement 6 tightens this: a non-empty bin accepts only its current SKU + batch. The implementation enforces this with sorted bin locks, an application occupancy check, and a partial unique database index.
- **Reference data auto-provisioning:** to make the required endpoints usable without separate master-data routes, `receive` creates unknown warehouses, bins, SKUs, and batches on first use. `move` creates an unknown destination bin in the source warehouse. `pick` and source references never auto-create. Bins have globally unique codes so `/inventory/{bin}` and `/transactions/{bin}` do not need a warehouse qualifier.
- **Single-line API:** each required transaction endpoint performs one line (one receive/pick or one source-to-destination move). The schema retains `line_no` and branch-style movement rows to support future multi-line requests.
- **Schema bootstrap:** tables, constraints, indexes, functions, and triggers are created idempotently by `init_db()` on startup under a PostgreSQL advisory lock. There is no Alembic migration chain yet; adding one is advisable before evolving a production schema.
- **History scope:** `/transactions/{bin}` returns full transaction lines for transactions where at least one movement leg touches the bin.
- **Performance limits:** operations on one bin serialize on that bin's row lock (consistency over hot-bin throughput). Depleted balance rows are retained and included in `GET /inventory/{bin}` and SSE snapshots, so response size grows with the number of different batches ever stored in a bin. There are no load/soak benchmarks yet.
- **Auth:** authentication and authorization are assumed to be handled upstream. `operator` and `device_id` are audited strings, not verified identities.

## Testing

The suite runs against a real PostgreSQL database and a live Uvicorn server. Tests truncate all application tables between cases.

```bash
export TEST_DATABASE_URL='postgresql+psycopg2://USER:PASSWORD@localhost:5432/warehouse_test'
python -m pytest -q
```

PowerShell equivalent:

```powershell
$env:TEST_DATABASE_URL = 'postgresql+psycopg2://USER:PASSWORD@localhost:5432/warehouse_test'
python -m pytest -q
```

If you use the Docker Compose database, create a separate test database there:

```bash
docker compose exec db createdb -U warehouse warehouse_test
```

This command assumes the default Compose user (`warehouse`); use your `POSTGRES_USER` value otherwise. Then point `TEST_DATABASE_URL` at `warehouse_test`. Never point it at a database whose data you want to keep.

The eleven required acceptance scenarios have individually named tests in `tests/test_required_scenarios.py`: receive 100 units, pick 20, move 20, insufficient stock, occupied-bin validation, sequential and concurrent duplicates, simultaneous picks of 8 and 5, failed moves, transaction history, and commit-only SSE notifications. [`DECISIONS.md`](DECISIONS.md) maps each scenario to its test and records the latest executed suite result.

Coverage includes:

- receive/pick/move functional flows, history pagination, and error responses
- bin occupancy rejection for different products and batches, and reuse after emptying
- atomic rollback of failed moves (including rollback of an auto-created destination bin)
- idempotent sequential retries, payload mismatch rejection, and failed-attempt reuse
- simultaneous duplicate receives/picks applying exactly once
- concurrent picks without overselling
- concurrent different-batch receives into one empty bin producing exactly one winner
- opposing concurrent moves completing without deadlock or lost updates
- stale offline pick rejection, same-ID retry after restock, and commit-order history
- database constraints, balance/ledger reconciliation, and immutability triggers
- SSE snapshot, event content, filtering, and absence of events for rejected or replayed requests
- persistence and cross-instance SSE fan-out using a second application instance
- request validation, query validation, timestamp-boundary validation, and consistent error envelopes

## Security notes

- Database credentials are read only from environment variables or an untracked `.env`. Do not commit `.env`; it is git-ignored.
- Never put a real password in `.env.example`, tests, Dockerfiles, or documentation; Compose requires `POSTGRES_PASSWORD` to be supplied externally.
- The API has no built-in authentication, authorization, or rate limiting. Put it behind a trusted gateway with TLS and authentication before exposing it outside a controlled environment.
- Error responses do not include stack traces or database connection details.

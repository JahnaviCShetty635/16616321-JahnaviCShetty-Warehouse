# Implementation Decisions and Status

Last verified: 2026-12-15.

Related documents: [`README.md`](README.md), [`DESIGN.md`](DESIGN.md), [`ASSUMPTIONS.md`](ASSUMPTIONS.md), [`PROMPTS.md`](PROMPTS.md).

## 1. What works

### Verified result

The complete suite was executed against a real PostgreSQL 16 instance (Docker container) and a live Uvicorn server:

```text
$ python -m pytest -q
.......................................................................  [100%]
71 passed in 77.51s (0:01:17)
```

No tests were skipped, xfailed, or mocked. Every test in the scenario table below was executed and passed. The 71 tests include the 11 required acceptance tests plus additional coverage for edge validation, offline conflict handling, ledger immutability, and cross-instance persistence/SSE fan-out.

### Required acceptance scenarios

All eleven required scenarios have dedicated end-to-end tests in `tests/test_required_scenarios.py`. They use the real application modules, real HTTP requests, and real PostgreSQL.

| # | Scenario | Test function | Result |
|---|---|---|---|
| 1 | Receive 100 units into an empty bin | `test_scenario_01_receive_100_units_into_empty_bin` | Passed |
| 2 | Pick 20, remaining quantity 80 | `test_scenario_02_pick_20_leaves_80` | Passed |
| 3 | Move 20, both bins correct | `test_scenario_03_move_20_updates_source_and_destination` | Passed |
| 4 | Pick more than available is rejected without change | `test_scenario_04_pick_above_available_is_rejected_without_change` | Passed |
| 5 | Different product/batch into occupied bin is rejected | `test_scenario_05_different_product_or_batch_into_occupied_bin_is_rejected` | Passed |
| 6 | Sequential duplicate `transaction_id` applied once | `test_scenario_06_sequential_duplicate_transaction_applies_once` | Passed |
| 7 | Two simultaneous duplicate requests apply once | `test_scenario_07_two_simultaneous_duplicate_requests_apply_once` | Passed |
| 8 | Simultaneous picks of 8 and 5 from 10: exactly one succeeds | `test_scenario_08_simultaneous_picks_of_8_and_5_have_exactly_one_winner` | Passed |
| 9 | Failed moves do not partially update either bin | `test_scenario_09_failed_moves_never_partially_update_either_bin` | Passed |
| 10 | History records commits and excludes rejected attempts, per design | `test_scenario_10_history_records_commits_and_excludes_rejected_attempts` | Passed |
| 11 | SSE publishes only for successful commits | `test_scenario_11_sse_publishes_only_for_successful_commits` | Passed |

**Important interpretation of scenario 10:** the approved `DESIGN.md` states: "Only committed transactions persist. A failed attempt leaves no header." Therefore "recorded correctly" means rejected attempts must **not** appear in `/transactions/{bin}`, must not consume an idempotency key, and must not create balance, movement, or event rows. Their outcome is reported through the HTTP error envelope. A separate rejection-audit table was not part of the approved design and was not added. The test verifies this behavior at both the API and database levels.

### Other verified behavior

- All six required endpoints plus `/health`.
- HTTP status codes, machine-readable error codes, error details, and validation messages.
- `Idempotent-Replayed: false/true` headers on transaction responses.
- `409 IDEMPOTENCY_KEY_REUSED` when the same `transaction_id` is sent with a different payload.
- Failed attempts can reuse the same `transaction_id` later after state changes.
- Atomic source debit + destination credit for moves, including rollback of an auto-created destination bin.
- Automatic provisioning of unknown warehouses, bins, SKUs, and batches on receive.
- Destination bin auto-creation on move in the source warehouse; cross-warehouse moves rejected with `422`.
- Database-level partial unique index rejects a second positive batch in one bin.
- Database check constraint rejects negative quantity.
- Database triggers reject `UPDATE`/`DELETE` on movements and events and reject changes to committed transaction fields.
- Balance rows equal the sum of movement rows per `(bin, batch)`.
- Transaction history keyset pagination; rejected and replayed requests are absent.
- SSE initial snapshot, live events, event IDs, per-balance versions, filter by bin, and absence of events for rejected/replayed requests.
- Concurrent picks from 10 units with 20 competing requests: exactly 10 succeed, 10 are rejected, final quantity is 0.
- Concurrent different-batch receives into an empty bin: exactly one wins, seven receive `409 BIN_OCCUPIED`.
- Opposing concurrent moves between two bins: all succeed, quantities and versions reconcile, no deadlock.
- Concurrent receive vs. move into one empty bin: exactly one wins; the loser leaves no partial effect.
- Request validation for JSON shape, unknown fields, UUIDs, quantities, identifiers, operator, timestamps, query parameters, malformed JSON, wrong content type, and unknown routes/methods.
- Offset-aware `occurred_at` values whose UTC conversion overflows (near year 0001/9999 with large offsets) return `422 VALIDATION_ERROR` rather than an internal error, with no partial mutation.
- Offline-style conflict: a stale queued pick is rejected with `409 INSUFFICIENT_STOCK` without side effects; retrying the same `transaction_id` after restock succeeds once; older `occurred_at` never reorders history; commit order remains authoritative.
- Persistence and cross-instance SSE: a second, freshly created application instance reads previously committed inventory and history from PostgreSQL; a commit made through the second instance is delivered to an SSE client connected to the first instance via `LISTEN/NOTIFY`.
- Docker image built successfully; the full Compose stack (`docker compose up -d --build`) was started, and a smoke test against port 8000 verified `/health`, a `RECEIVE` commit, and `GET /inventory/COMPOSE-BIN` returning the committed quantity; the stack and volume were then removed.

## 2. What partly works

- **Multi-line transactions:** the database schema has `line_no` and supports multiple movement legs, but each API endpoint accepts one SKU/batch line per request. Multi-line requests are supported only at the storage-model level.
- **SSE failure recovery:** snapshot-on-connect, bounded subscriber queues, slow-consumer disconnect, listener reconnect callbacks, and forced resync are implemented. Automated tests cover snapshot content, commit-only events, filtering, event ordering relative to failed/replayed requests, and fan-out from a second application instance. Listener drop/reconnect, queue overflow, and heartbeat timing are not covered by dedicated end-to-end tests.
- **Multi-worker operation:** each API instance starts its own `LISTEN` connection and in-process bus. Cross-instance fan-out is tested with two independent application instances in one process, but separate OS worker processes and multi-process failover are not exercised.
- **Process-restart persistence:** a fresh application instance reads previously committed data and the Compose stack starts against a fresh PostgreSQL volume. A full OS process stop/restart cycle against an existing volume and backup/restore procedures are not automated in the test suite.
- **Offline operation:** idempotent retries, same-ID replays, optional `occurred_at`, and commit-time validation are implemented and tested, including a stale queued pick that is rejected and later retried with the same ID. There is no dedicated offline sync endpoint, local client queue, or client SDK.
- **Operator identity:** `operator` and `device_id` are required/optional audited strings. Authentication and authorization are not implemented; this only works behind a trusted upstream gateway.
- **Schema lifecycle:** startup bootstrap creates/repairs tables, indexes, functions, and triggers idempotently under an advisory lock. There is no versioned migration chain (Alembic) for upgrading an existing production schema in place.
- **Reference data:** auto-provisioning makes the required endpoints self-contained, but there is no master-data administration, deactivation, typo protection, or per-warehouse bin-code namespace. Bin codes are globally unique in this implementation.
- **Rejected-attempt observability:** rejections are visible in the HTTP response and standard application error logs only. There is no persisted rejection audit table or metrics endpoint.
- **Performance:** operations on one bin serialize on its row lock (consistency over hot-bin throughput). Zero-quantity balance rows are retained and included in `GET /inventory/{bin}` and SSE snapshots, so response size grows with batch churn in a hot bin. There are no load/soak benchmarks, query-plan measurements, or application-level request-body/statement timeouts.

## 3. What I did not do

- No authentication, authorization, API keys, tenant isolation, rate limiting, CORS policy, or operator verification.
- No reservation/allocation workflow, two-phase pick/confirm, backorders, negative-stock allowance, or order management.
- No FEFO/FIFO selection, expiry dates, quality holds, quarantine status, serial-number tracking, or batch splitting/relabeling.
- No cycle counts, stock adjustments, returns workflow, or cost/valuation.
- No fractional quantities or unit-of-measure conversion (all quantities are whole numbers in one base unit per SKU).
- No cross-warehouse transfers; such moves are explicitly rejected with `422`.
- No multi-line request schemas, bulk sync endpoint, or offline client application.
- No Alembic migrations, backup/restore automation, high-availability PostgreSQL setup, partitioning, or archival policy.
- No durable ordered SSE replay, per-client persistent cursors, `Last-Event-ID` replay, Redis, Kafka, or WebSocket transport.
- No master-data CRUD endpoints, batch expiry/status model, or admin UI.
- No sustained load, soak, latency, or performance benchmarking; no CI pipeline configuration or production deployment manifests.
- No frontend.

## 4. Architecture Decision Records

### ADR-001 — Synchronous SQLAlchemy/psycopg2 for mutations; async SSE with a listener thread

- **Decision:** Use SQLAlchemy 2.0 with `psycopg2` for all reads and writes. FastAPI runs the synchronous mutation/read handlers in its threadpool. The SSE endpoint is async and receives events from an in-process bus; a dedicated daemon thread per worker holds the PostgreSQL `LISTEN` connection and schedules bus callbacks on the event loop.
- **Alternatives:** Async SQLAlchemy with `asyncpg` and async endpoints throughout; separate worker process for SSE fan-out; polling from each SSE connection.
- **Why:** The correctness-critical path is ordinary database transactions, row locks, and `ON CONFLICT`. Synchronous SQLAlchemy with psycopg2 is simple to reason about and debug, and psycopg2 supports `LISTEN/NOTIFY` directly. The async boundary is isolated to the streaming endpoint and bus.
- **Revisit if:** High connection counts or sustained throughput make threadpool usage a bottleneck, or the team standardizes on fully async database access. The listener uses its own non-pooled DB connection, so PgBouncer transaction pooling does not affect it.

### ADR-002 — `transactions` primary key as the idempotency mechanism

- **Decision:** Every mutation requires a client-generated UUID `transaction_id`, which is the primary key of `transactions`. The handler first executes `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`. If the insert succeeds, the operation proceeds and the final response is stored in `transactions.result` before commit. If it conflicts, the existing row's request hash and stored result determine replay (`201`, `Idempotent-Replayed: true`) or rejection (`409 IDEMPOTENCY_KEY_REUSED`).
- **Alternatives:** Separate `idempotency_keys` table with TTL; Redis-based idempotency cache; `Idempotency-Key` header separate from a server-generated transaction ID; check-then-insert in application code.
- **Why:** The idempotency claim commits atomically with the stock effect. The unique index safely serializes simultaneous duplicate requests: later inserts wait for the winner; if it commits they replay, if it rolls back one waiter proceeds. No extra datastore or cleanup job is needed.
- **Revisit if:** Ledger retention is shortened and archived idempotency keys require tombstones; multi-tenant deployment requires `(tenant_id, transaction_id)` uniqueness; full raw request bodies must be retained for dispute handling rather than only hash + stored response.

### ADR-003 — Bin-level row locks plus conditional balance SQL

- **Decision:** Resolve reference rows, then lock every involved bin row with `SELECT ... FOR UPDATE` in a canonical order (sorted by bin UUID). Under those locks, check occupancy, apply debits with `UPDATE ... WHERE quantity >= quantity`, and apply credits with `INSERT ... ON CONFLICT DO UPDATE`. Add `CHECK (quantity >= 0)` and retry the whole transaction with capped jittered backoff on `40P01`/`40001`.
- **Alternatives:** Lock balance rows only; `SERIALIZABLE` isolation; PostgreSQL advisory locks; optimistic concurrency with version compare-and-swap; single `UPDATE ... FROM` statement.
- **Why:** Requirement 6 makes occupancy a property of the bin, not just of one `(bin, batch)` balance row. Locking the bin serializes occupancy checks against concurrent receipts, picks, and moves into or out of that bin. Sorting lock order prevents deadlocks between opposing moves and multi-bin operations. Conditional SQL provides a second defense against negative stock.
- **Revisit if:** Extremely hot bins become a throughput bottleneck. At that point, consider partitioning or sharded counters only if the single-batch-per-bin rule and strict serializability per bin can still be guaranteed.

### ADR-004 — One active batch per non-empty bin enforced at two layers

- **Decision:** In addition to the bin lock and application occupancy check, create a partial unique index `uq_inventory_balances_nonempty_bin` on `inventory_balances (bin_id) WHERE quantity > 0`. A bin may have zero rows for several former batches; only one can have positive quantity. Different product/batch entry returns `409 BIN_OCCUPIED`.
- **Alternatives:** Application-only check; a `current_batch_id` denormalized column on `bins`; a deferred constraint trigger; disallowing zero rows entirely.
- **Why:** The index enforces the invariant even if application logic is bypassed. The application-level check provides a useful error message with current and requested SKU/batch details.
- **Revisit if:** Mixed-lot bins become a supported business requirement. Removing the index also requires revisiting the locking granularity, because occupancy of a bin would no longer be an exclusive property.

### ADR-005 — Materialized balances plus append-only movements and immutable transaction triggers

- **Decision:** Keep current stock in `inventory_balances` and every stock effect in append-only `inventory_movements`. Insert both in one transaction. Add triggers that reject `UPDATE`/`DELETE` on movements/events and reject deletes or changes to committed transaction fields. The transaction `result` column may only transition once from SQL `NULL` to a value. Every committed transaction has one `inventory_events` row.
- **Alternatives:** Compute current stock from the ledger on every read; event sourcing as the only state; allow balance rebuilds by replaying the ledger; rely only on application discipline for immutability.
- **Why:** Current-inventory reads are simple and fast; the ledger remains the audit source of truth and can be reconciled against balances. Database triggers make immutability a database guarantee rather than a convention.
- **Revisit if:** Ledger volume requires partitioning or archival, or the operation model expands to multiple lines/bins per transaction and requires different locking/aggregation semantics.

### ADR-006 — Transactional outbox plus `LISTEN/NOTIFY`, per-worker fan-out, snapshot/version SSE

- **Decision:** Write one `inventory_events` row per committed transaction. An `AFTER INSERT` trigger calls `pg_notify('inventory_events', event_id)`. Each worker holds one dedicated `LISTEN` connection, processes notifications sequentially, loads the committed event, and publishes it to local subscriber queues. SSE clients receive a filtered `snapshot` after registering, then `inventory` events with absolute quantities and per-balance versions. Slow subscribers are disconnected when their bounded queue fills.
- **Alternatives:** Poll the events table on a timer; WebSockets; Redis Pub/Sub; Kafka; SSE directly from PostgreSQL notifications with no outbox; replay from `Last-Event-ID`.
- **Why:** PostgreSQL delivers notifications only after commit, so rolled-back transactions never emit events. The outbox row makes the event durable and lets the listener fetch a payload larger than the `NOTIFY` limit. Every worker receives the notification, so a client can be connected to any worker. Per-balance versions let clients ignore duplicates and recover from reconnects via a fresh snapshot without an ordered replay log.
- **Revisit if:** Clients require ordered durable replay, event history longer than the ledger, or millions of concurrent streams. Those needs favor a log-based broker with consumer offsets or a dedicated fan-out service.

### ADR-007 — Auto-provision reference data and global bin codes

- **Decision:** `POST /inventory/receive` creates unknown warehouses, SKUs, batches, and bins within the transaction. `POST /inventory/move` creates an unknown destination bin in the source warehouse. `POST /inventory/pick` and move source references require existing rows. `bins.code` is globally unique.
- **Alternatives:** Strict master-data validation with 404 for unknown references; separate master-data CRUD endpoints; a CLI seed command; bin UUIDs in API paths instead of codes.
- **Why:** The follow-up brief specified only six endpoints and required them to be usable directly. Without master-data routes, strict validation would make the API unusable from a clean database. Global bin codes allow `/inventory/{bin}` and `/transactions/{bin}` to resolve a bin without a warehouse qualifier. This is a documented deviation from the pre-provisioned master-data assumption in `ASSUMPTIONS.md` (A6).
- **Revisit if:** Master data is governed by another system, typo protection is required, or multiple warehouses legitimately reuse the same bin code. Add explicit reference endpoints/CLI and change the route shape or scope bin codes per warehouse.

### ADR-008 — HTTP semantics and error envelope

- **Decision:** New commits return `201`; idempotent replays return the original stored `201` body with `Idempotent-Replayed: true`. Expected failures use a single envelope `{"error": {"code", "message", "details"}}`: `404` for missing references, `409` for business/state conflicts and payload/idempotency reuse, `422` for validation and semantic rules (same-bin/cross-warehouse move), `503` for unavailable stream/retry exhaustion, and `500` for unexpected errors.
- **Alternatives:** `200` for replays; raw `400` for all client errors; RFC 7807 `application/problem+json`; FastAPI's default `{"detail": ...}` validation shape.
- **Why:** Stable machine-readable codes are testable and useful to clients; `details` carries context such as requested vs. available quantity without parsing prose. Keeping the replay status identical simplifies clients that treat every successful response as a committed transaction.
- **Revisit if:** API consumers require `200` for replays, or an organization-wide problem-details standard is mandated.

### ADR-009 — Idempotent startup schema bootstrap; environment-only configuration

- **Decision:** Create tables/indexes/constraints via SQLAlchemy metadata and apply extra functions/triggers via separate DDL statements in `init_db()`, serialized by a PostgreSQL advisory lock. Read `DATABASE_URL` and all other settings from environment variables / an untracked `.env`. No credentials appear in tracked files.
- **Alternatives:** Alembic migration chain; external migration job; hard-coded development defaults; a committed configuration file with secrets.
- **Why:** The application must start against an empty database for review and tests without a separate setup step. The bootstrap is idempotent and safe for multiple local workers. Raw DB-API execution avoids psycopg2 interpreting `%` in PL/pgSQL bodies as parameters.
- **Revisit if:** The schema evolves after deployment, multiple versions run concurrently, or migrations must be audited/rolled back. At that point, move bootstrap DDL into versioned migrations and remove automatic DDL from normal startup.

### ADR-010 — Real PostgreSQL and live-server integration tests

- **Decision:** Pytest fixtures start Uvicorn in a thread on a free local port and run all tests over HTTP against a dedicated PostgreSQL database. An autouse fixture truncates all application tables before each test. Concurrency tests use a barrier and separate HTTP connections/threads. SSE tests consume a real streaming response in a background thread; one persistence/fan-out test starts a second application instance on another port against the same database.
- **Alternatives:** FastAPI `TestClient` with mocked sessions; SQLite in-memory; direct service-layer unit tests only; Testcontainers per session.
- **Why:** Row locks, `ON CONFLICT` wait behavior, partial unique indexes, triggers, `LISTEN/NOTIFY`, and SSE streaming cannot be faithfully validated with mocks or SQLite. Separate tests cannot leak data because every test starts from truncated tables.
- **Revisit if:** CI cannot provide PostgreSQL (then provision a service container) or suite duration becomes excessive (then consider parallel per-worker schemas or session-scoped data isolation while keeping concurrency tests isolated).

## 5. Where the AI was wrong and how it was caught

| # | Mistake | How it was caught | Fix / outcome |
|---|---|---|---|
| 1 | First schema bootstrap ran PL/pgSQL DDL through SQLAlchemy `exec_driver_sql`; psycopg2 tried to interpret `%` characters in `RAISE EXCEPTION` as bind parameters, failing with `TypeError: immutabledict is not a sequence`. | Ran `init_db()` against real PostgreSQL before running tests. | Bootstrap statements are now separate strings executed through the raw DB-API cursor in `app/db.py`. Schema creation then succeeded. |
| 2 | `app/realtime/listener.py` imported both `select` module and SQLAlchemy `select` under the same name. At runtime `select.select(...)` raised `'function' object has no attribute 'select'`, causing a continuous listener reconnect loop. | First pytest run logged listener errors/reconnects; the full test failure log exposed the cause. | Renamed the module import to `select_module`; the listener connected and SSE tests passed. |
| 3 | `transactions.result` used SQLAlchemy `JSONB` with its default `none_as_null=False`. The initial Python `None` was stored as JSONB `'null'`, not SQL `NULL`, so the immutability trigger treated the initial row as already having a result and rejected the legitimate result update. All mutations returned `500`. | First full pytest run showed `Committed transaction fields are immutable` in tracebacks for the result `UPDATE`. | Set `JSONB(none_as_null=True)` on `Transaction.result`; the trigger now permits exactly one `NULL -> result` update before commit. |
| 4 | Timestamp output was inconsistent: stored results and SSE used `+00:00`, while Pydantic's read-endpoint serialization emitted `Z`. | `test_receive_creates_inventory_and_history` failed on exact equality between the POST response and GET inventory `updated_at`. | `to_iso_utc()` now emits UTC with a `Z` suffix, matching Pydantic and making all responses consistent. |
| 5 | AI-written test expectation was wrong for opposing moves: it expected two receive transactions in each bin's history, but each bin only received once. | `test_opposing_concurrent_moves_are_deadlock_free_and_consistent` failed with 17 actual vs. 18 expected. | Corrected the expected count to `1 + len(bodies)`; behavior was already correct. |
| 6 | AI-written validation case treated `"BIN\n"` as invalid, but leading/trailing whitespace is intentionally trimmed before validation, making it the valid code `"BIN"`. | `test_identifier_format_is_validated[BIN\n]` returned `201` instead of `422`. | Changed the invalid sample to internal control character `"BIN\nX"`, which is rejected as intended. |
| 7 | Drafting the acceptance-scenario test briefly left an invalid no-op helper call with an empty request list, plus stray placeholder assertions in scenario 10. | Caught during self-review before running the new tests. | Removed the unused call/assertions and ran the scenario file; 11/11 passed. |
| 8 | Initial `DESIGN.md` was 1,660 words, over the requested approximately 1–2 page target. | Checked word counts with a shell command after writing. | Trimmed `DESIGN.md` to about 1,245 words while preserving the required design topics. |
| 9 | `occurred_at` values near year 0001/9999 with large UTC offsets passed Pydantic's `AwareDatetime` check but overflowed Python's datetime range when converted to UTC in `as_utc()`. The request returned `500 INTERNAL_ERROR` instead of a validation error. | Manual boundary probe during the strict evaluation (`TestClient`, `raise_server_exceptions=False`) produced tracebacks with `OverflowError: date value out of range` and two `500` responses. | Added an `occurred_at` field validator in `app/schemas.py` that normalizes to UTC and reports overflow as a validation error (`422`). Added two parametrized regression tests; all tests pass. |

After fixes 1–4, the application test suite passed. Fix 9 was found later during the strict evaluation and was covered by two new regression tests. Final full run after all fixes and added tests: **71 passed in 77.51s**, with no warnings or skipped tests. No known failing tests remain.

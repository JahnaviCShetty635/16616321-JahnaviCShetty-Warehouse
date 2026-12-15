# Design: Resilient Warehouse Material Flow Engine

**Status:** Proposal for approval. No application code has been written.

## 1. Scope and invariants

Stock is tracked by `(bin_id, batch_id)`. A batch is a lot of one SKU; quantities are whole, non-negative numbers in the SKU's base unit.

- **Receive:** add stock to an explicit bin and batch. A receipt may introduce a batch identified by `(sku_id, batch_code)`.
- **Pick:** immediately remove stock from an explicit bin and batch; no reservation step, no automatic batch selection.
- **Move:** transfer stock between two bins while keeping the same batch.
- **Read:** current inventory, transaction history, and SSE streams.

Routes: `POST /v1/receipts`, `/v1/picks`, `/v1/moves`; `GET /v1/inventory`, `/v1/transactions[/{id}]`, `/v1/inventory/events` (SSE). Mutations carry a client-generated `transaction_id` UUID.

On every commit: balances stay non-negative; every change writes immutable movements and one event in the same DB transaction; no update crosses batches; transactions are all-or-nothing. `inventory_balances` is a materialized projection that must equal the sum of movements per `(bin_id, batch_id)`; the ledger is authoritative.

## 2. Schema

```text
warehouses(id PK, code UNIQUE, name)
bins(id PK, warehouse_id FK, code, UNIQUE(warehouse_id, code))
skus(id PK, code UNIQUE, name)
batches(id PK, sku_id FK, batch_code, UNIQUE(sku_id, batch_code))

inventory_balances(bin_id FK, batch_id FK, quantity BIGINT, version BIGINT, updated_at,
                   PK(bin_id, batch_id), CHECK(quantity >= 0))

transactions(transaction_id UUID PK, seq BIGSERIAL UNIQUE, kind, request_hash,
             occurred_at, recorded_at, actor_id, device_id, result JSONB)

inventory_movements(transaction_id FK, line_no, bin_id FK, batch_id FK, quantity_delta BIGINT,
                    PK(transaction_id, line_no, bin_id), CHECK(quantity_delta <> 0))

inventory_events(event_id UUID PK, transaction_id UNIQUE FK, payload JSONB, created_at)
```

- `RECEIVE` or `PICK` lines produce one signed movement row; a `MOVE` produces positive and negative rows sharing `(transaction_id, line_no, batch_id)` with different bins.
- Movements and events are append-only; balance rows are mutable and retained at zero. `version` starts at 1 and increments whenever a transaction touches a balance, even at net zero.
- `result` stores the status and body for replay; `seq` orders history; `occurred_at` is client metadata only. Indexes cover batch lookups, movement filters, and history.

## 3. Race conditions and concurrent updates

| Race | Control |
|---|---|
| Concurrent receipts to a new balance | Atomic upsert. |
| Competing picks or moves on one balance | Conditional `UPDATE` (`quantity >= outgoing`) plus `CHECK (quantity >= 0)`. |
| Opposite/overlapping moves, multi-line operations | Sorted balance-key order; bounded deadlock retry. |
| Retry or simultaneous duplicate request | Primary-key claim and stored-result replay in one transaction. |
| Same ID, different payload | Hash mismatch: `409`, no writes. |
| A later line fails | Single transaction rolls back everything. |
| Concurrent creation of the same batch | Unique `(sku_id, batch_code)`. |
| Commit vs. SSE publication | Transactional event plus at-commit `NOTIFY`; snapshot resync on failure. |
| Stale offline pick syncs late | Validate at commit; reject atomically if stock is insufficient. |

**Write path (READ COMMITTED):**

1. Validate and begin one database transaction.
2. Claim the idempotency key (§4); if it exists, replay or reject and stop.
3. Resolve references. Receipts may create a batch; picks and moves require an existing one.
4. Aggregate legs per balance key into `outgoing`, `incoming`, and `net`; sort keys by `(bin_id, batch_id)`.
5. Apply each key once, in order. The `UPDATE` handles keys with outgoing quantity by checking opening stock, then applying the net change; the upsert handles pure additions.

```sql
UPDATE inventory_balances
SET quantity = quantity + :net, version = version + 1, updated_at = now()
WHERE bin_id = :bin AND batch_id = :batch AND quantity >= :outgoing
RETURNING quantity, version;

INSERT INTO inventory_balances (bin_id, batch_id, quantity, version, updated_at)
VALUES (:bin, :batch, :net, 1, now())
ON CONFLICT (bin_id, batch_id) DO UPDATE
SET quantity = inventory_balances.quantity + EXCLUDED.quantity,
    version = inventory_balances.version + 1, updated_at = now()
RETURNING quantity, version;
```

6. No row from the `UPDATE` means insufficient stock: roll back with `409 INSUFFICIENT_STOCK`. Otherwise insert movements, store the result, and insert the event.
7. Commit. The event trigger calls `pg_notify('inventory_events', event_id)`; PostgreSQL delivers it only after commit.

Locks are held to commit. Outgoing is checked against opening stock, so incoming lines cannot fund outgoing ones. Deadlocks and serialization failures (`40P01`, `40001`) restart the whole transaction with capped, jittered backoff, including the claim. Reads lock nothing.

## 4. Duplicate transaction IDs

`transaction_id` is the idempotency key. The transaction first runs `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`. The fingerprint is SHA-256 over canonical `{kind, body}`.

- **Existing ID, same fingerprint:** return the stored status and body; no stock work.
- **Existing ID, different fingerprint:** return `409 IDEMPOTENCY_KEY_REUSED`; no stock work.
- **Simultaneous duplicates:** the primary key makes the second insert wait. If the first commits, the second replays its result; if it rolls back, the second inserts and processes normally. This avoids check-then-insert and a separate idempotency table.
- **Lost response:** header, result, movements, balances, and event commit together, so a retry either replays the committed result or processes once.

Only committed transactions persist; failed attempts leave no header and may be retried later. Records live as long as the ledger, with no TTL.

## 5. Batch isolation

Isolation is structural. A batch belongs to one SKU and has an immutable identity. Every balance key and movement row names one batch. Both legs of a move use the same `batch_id`, so stock cannot merge with another lot or change identity. Picks and moves require an explicit batch: there is no SKU-only lookup, fallback batch, FIFO/FEFO substitution, or relabel operation. A transaction may span batches, but each line resolves to its exact balance key and all lines remain atomic.

## 6. Offline transactions

Offline clients queue each operation with its UUID and optional `occurred_at`, `device_id`, and actor, then replay with the same UUID until they receive a definitive result. Server commit time is authoritative; device clocks never order events. Stock is not reserved or locked while a device is offline, so queued picks and moves are checked against current stock when they sync. If stock is gone they are rejected without effect or automatic batch substitution. A sync envelope of several operations is not atomic; each item is an independent all-or-nothing transaction.

## 7. SSE updates

- **Outbox:** the event is written in the same transaction; an insert trigger calls `pg_notify` at commit, never on rollback.
- **Fan-out:** each API worker runs one `LISTEN` connection and handles notifications sequentially, loading the committed event and publishing it to its local subscribers. Every worker is notified, so any connected client gets updates. SSE clients hold no database connection or lock.
- **Connection protocol:** register a bounded queue, send a consistent balance `snapshot`, drain queued events, then stream `inventory` events with heartbeats. Registering before the snapshot closes the gap between them. Events carry `transaction_id`, `kind`, and every touched balance with its absolute `quantity` and new `version`; a move's two balances stay in one event.
- **Client contract:** apply a balance only if its version is newer; ignore duplicates and stale events. A version jump, malformed event, or reconnect triggers a fresh snapshot.
- **Failure/backpressure:** a client whose queue fills is disconnected rather than blocking commits. A dropped listener closes or resyncs affected streams. Reconnects always start from a snapshot; event IDs are informative, not replay cursors.

## 8. Verification

Pytest tests will run against real PostgreSQL, since row locks, upserts, constraints, and `LISTEN/NOTIFY` are not faithfully reproducible on SQLite. Concurrency tests use independent connections and assert invariants: no negative balances, balances equal movement sums, and one event per committed transaction. Trade-offs and open questions are in `ASSUMPTIONS.md`.

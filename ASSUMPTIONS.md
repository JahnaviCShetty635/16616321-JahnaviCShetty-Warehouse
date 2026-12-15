# Assumptions and Trade-offs

**Status:** Proposed for approval. This document records decisions made where the brief is silent. Each assumption should be confirmed or corrected before implementation.

## 1. Domain assumptions

| ID | Assumption | Consequence if wrong |
|---|---|---|
| A1 | **"Batch" means an inventory lot of one SKU**, not a bulk API request. Its identity is `(sku_id, batch_code)` and is immutable. A receipt may create a batch; picks and moves require it to exist. | If request batching was intended, that is a separate API feature and needs its own atomicity and partial-failure rules. The batch-isolation design in `DESIGN.md` would not satisfy it. |
| A2 | **Picking is an immediate decrement of on-hand stock.** There is no order allocation, reserve-then-confirm step, backorder, or negative stock. | A two-phase workflow needs reserved quantity, reservation ownership/expiry, and a confirm/cancel lifecycle; current quantity would no longer equal available-to-promise. |
| A3 | **A move transfers the same batch between two distinct bins in the same warehouse.** Same-bin moves are rejected. | Cross-warehouse transfers or batch transformations need explicit business rules and possibly separate in-transit states. |
| A4 | **Quantities are whole numbers in one base unit of measure per SKU.** A line quantity must be greater than zero; no unit conversions or fractional quantities. | Fractional units would require exact `NUMERIC` arithmetic with a defined scale, never floating point, and rounding rules at operation boundaries. |
| A5 | **Every line in a multi-line transaction must be feasible against stock at transaction start.** Incoming stock in one line cannot satisfy an outgoing line in the same transaction. | If sequential, line-order-dependent feasibility is required, the write path must apply lines in request order and define what happens when an earlier line enables a later one. |
| A6 | **Only receive, pick, and move change stock.** Returns are receipts; corrections and cycle-count adjustments are compensating transactions. Warehouses, bins, and SKUs are pre-provisioned master data; bin blocking, SKU holds, expiry/FEFO, serial numbers, and quality status are out of scope. | Adding holds or adjustments introduces additional state transitions, audit requirements, and rules about which batches may move or be picked. |
| A7 | **The deployment is single-tenant, and authentication is handled upstream.** `actor_id` and `device_id` are trusted audit attributes, not security boundaries. | Multi-tenancy requires tenant keys in uniqueness constraints and every query. Exposing the API directly requires authentication and authorization that are not part of this design. |
| A8 | **Timestamps are UTC.** `occurred_at` is an optional, unverified client claim stored for audit only; server `recorded_at` and commit order are authoritative. | Business rules that depend on event time (for example, backdated stock) would need a separate temporal model and conflict rules. |
| A9 | **Zero-quantity balance rows are retained and may appear in inventory responses.** Current inventory reflects committed balances only; there is no reserved or in-transit quantity. | If zero rows must be hidden, that is a response-filtering choice; retaining them simplifies version tracking and audit reconciliation. |

## 2. API, idempotency, and offline assumptions

| ID | Assumption | Consequence if wrong |
|---|---|---|
| A10 | **Every mutation carries a client-generated `transaction_id` UUID that uniquely identifies one logical operation.** The same ID with the same canonical `{kind, body}` is a retry and replays the stored result; the same ID with a different payload is rejected with `409`. Retrying with an edited payload requires a new ID. | Server-generated IDs would remove client discipline but make offline retry and response-loss recovery much harder. Scoping IDs per tenant or client would require changing the primary key. |
| A11 | **Only committed transactions are recorded.** A failed attempt leaves no idempotency record, so the same request may succeed if retried later after stock or references change. Clients must not reuse an ID for a different operation. | If failures must replay deterministically forever, failures would also need to be persisted, including conflicts. |
| A12 | **Idempotency records are retained as long as the ledger.** There is no TTL or purge job. | Purging old transactions would require a separate tombstone of IDs and request hashes so late offline retries cannot be applied twice. |
| A13 | **Offline clients retry ambiguous outcomes** (timeouts, connection errors, `5xx`) with the same ID and preserve their own local queue order. A `4xx` business rejection is surfaced to the user or client workflow; the server does not automatically substitute another batch, reserve stock, or roll back earlier offline operations. | If stale offline work should be auto-resolved (for example, pick another batch), that is a new business workflow with its own audit semantics. |
| A14 | **A sync envelope containing several offline operations is not atomic.** Each item is an independent transaction with its own ID and result; some items may succeed while others fail. | If the business requires all-or-nothing sync across operations, a coordinating transaction ID and a different ledger model are needed. |
| A15 | **SSE consumers implement the snapshot-plus-version contract.** They load the initial snapshot, ignore events whose per-balance `version` is not newer, and refetch a snapshot on reconnect, detected version gap, or parse failure. | A client that naively applies every event can stall on duplicates or miss changes. Durable ordered replay per client would require persistent consumer cursors and a gap-free log. |
| A16 | **SSE is a self-healing, at-least-once notification stream, not a durable ordered event bus.** Event IDs are not replay cursors; reconnecting always starts from a fresh snapshot. Known delivery failures (queue overflow, listener loss) force disconnect or resync. | Strict end-to-end event-history replay or audit from the stream would require a different delivery design; the transaction history API remains the audit source of truth. |

## 3. Environment and operating assumptions

| ID | Assumption | Consequence if wrong |
|---|---|---|
| A17 | **PostgreSQL is the single system of record and primary write database.** PgBouncer or other transaction-pooling proxies, if used, must support the required session behavior for the dedicated `LISTEN` connection or that connection must bypass the pool. | An eventually consistent stock store or multi-primary writes would invalidate the conditional-update and locking model. |
| A18 | **Deployment uses one PostgreSQL primary and multiple stateless API workers.** The HTTP proxy supports long-lived streaming responses with buffering disabled; heartbeats are sent regularly. | A buffering proxy would make SSE appear stalled. PostgreSQL failover must reconnect listeners and trigger resyncs. |
| A19 | **Writes are synchronous and consistency-first.** If PostgreSQL is unavailable, mutations fail rather than being accepted locally or asynchronously. | Accepting writes during a database outage would require a durable intake queue plus deduplication, and would change when stock becomes authoritative. |
| A20 | **Tentative limits:** up to 500 lines per transaction, bounded request bodies, and bounded SSE subscriber queues. These are configuration starting points, not measured capacity guarantees. | Very large transactions increase lock hold time and event payload size; load testing is required to validate real limits. |
| A21 | **`BIGINT` is sufficient for quantities and balances**, and all quantities are non-negative. | Extreme volumes or fractional units require a different numeric type. |

## 4. Trade-offs accepted

| Trade-off | What is gained | What is paid |
|---|---|---|
| Synchronous, strongly consistent writes instead of accepting offline work first | Stock never oversells because of stale offline data; every accepted transaction is already durable and visible | Offline picks can be rejected at sync time; availability depends on PostgreSQL being reachable |
| `READ COMMITTED` plus atomic conditional writes and ordered row locks instead of `SERIALIZABLE` | Fewer serialization aborts under contention | Correctness depends on disciplined lock ordering, pre-transaction feasibility checks, and retry handling; these need dedicated concurrency tests |
| Materialized balances alongside the immutable movement ledger | Constant-time current-inventory reads and simple queries | Two representations to keep consistent; one database transaction, a non-negative constraint, and reconciliation checks are required |
| The `transactions` table is also the idempotency store | No extra table or TTL, and the idempotency record commits atomically with the stock effect | The ledger grows forever, and raw original request bodies are not retained unless added separately; only the hash and result are stored |
| Transactional outbox plus `LISTEN/NOTIFY` and per-balance versions | No Redis/Kafka dependency, multi-worker fan-out, no phantom events, simple operations | At-least-once delivery, no ordered replay, and extra client logic for snapshots and versions |
| Whole-transaction netting with pre-transaction feasibility | Result does not depend on line order; opposing moves can be aggregated cleanly | Stock received earlier in the same transaction is unavailable to later outgoing lines |
| Explicit batch selection with no automatic FEFO/FIFO | Deterministic batch isolation, simpler offline behavior, and clear auditability | Operators must choose a valid batch; a stale pick is rejected rather than automatically redirected |
| Append-only ledger with no edit or delete operations | Strong audit trail; balances cannot be silently rewritten | Mistakes require compensating transactions, which can make history longer and require operator training |
| Integer base units | Simple, exact arithmetic and constraints | No fractional quantities or UoM conversion without a schema change |

## 5. Open questions requiring approval

1. Does "batch isolation" mean **inventory lot/batch** isolation as designed, or isolation of bulk request batches? If the latter, what exactly must be atomic and isolated?
2. Is picking immediate, or should there be a reserve/confirm workflow with a notion of available-to-promise?
3. Must moves support cross-warehouse transfers, or is same-warehouse, bin-to-bin sufficient?
4. Are integer base units sufficient, or are fractional quantities and UoM conversions required?
5. When an offline pick fails because stock was consumed, should the API only reject it (current design), or should it support an explicit substitute-batch/reallocation workflow?
6. Is snapshot-plus-version SSE with reconnect resync sufficient, or is ordered durable replay to clients required?
7. What are the authentication/multi-tenancy, retention, and audit requirements?
8. Are the proposed limits (500 lines per transaction, bounded request size and subscriber queues) acceptable starting points?

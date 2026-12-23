# payment-ledger-engine

An event-driven double-entry payment and ledger backend built with **Java**, **Spring Boot 4.0.10**, **Hibernate 7**, **PostgreSQL**, **Redis**, and **Apache Kafka**. Built to model core fintech reliability guarantees: SHA-256 tamper-proof idempotency, programmatic transaction boundaries, deadlock-safe pessimistic locking, append-only ledger immutability, cursor-paginated statements, transactional outbox publishing, HMAC-SHA256 timestamped webhooks with retries/DLT, and verification via **18 JUnit 5 tests** plus **k6** concurrency scripts.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Backend** | Java, Spring Boot `4.0.10`, Hibernate `7`, Spring Data JPA, `TransactionTemplate`, `JdbcTemplate`, `RestClient` |
| **Database** | PostgreSQL (`NUMERIC(19,4)`, PL/pgSQL triggers, composite B-tree keyset index, `FOR UPDATE SKIP LOCKED`) |
| **Idempotency & Dedup** | Redis (`SET NX EX`, SHA-256 payload fingerprinting, 3-state consumer deduplication) |
| **Messaging & Webhooks** | Apache Kafka (`acks=all`, `enable.idempotence=true`, 3 partitions + `.DLT`), Transactional Outbox Pattern, HMAC-SHA256 signed HTTP webhooks |
| **Testing** | JUnit 5, Mockito (**16** unit tests), `@SpringBootTest` + `CountDownLatch` (**2** integration tests), k6 (HTTP concurrency tests) |
| **Local Infra** | Docker (PostgreSQL, Redis, Kafka), Maven Wrapper (`mvnw`) |

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client / k6"] -->|"POST /payments\nPOST /refund"| API["Spring Boot API\n(port 8081)"]
    Client -->|"GET /accounts/{id}/ledger"| ReadAPI["LedgerQueryService\n(Keyset Cursor)"]
    API -->|"1. SHA-256 fingerprint\n& SET NX EX"| Redis["Redis"]
    API -->|"2. TransactionTemplate\n(sorted UUID FOR UPDATE)"| PG[("PostgreSQL\naccounts / payment_transactions\nledger_entries / outbox_events")]
    ReadAPI -->|"idx_ledger_entries_account_cursor\n(limit + 1 probe)"| PG
    PG -.->|"OutboxPublisherService\n(FOR UPDATE SKIP LOCKED)"| Kafka["Kafka: payment-events\n(3 partitions, key=tx.id,\nheader=X-Event-Id)"]
    Kafka --> Audit["ledger-audit-group"]
    Kafka --> WH["WebhookDispatcherConsumer\n(webhook-delivery-group)"]
    WH <-->|"3-state dedup\nCLAIMED / DONE / IN_PROGRESS"| Redis
    WH -->|"HMAC-SHA256\n(3s connect / 5s read)"| Merchant["Merchant Endpoint"]
    WH -.->|"1s -> 2s -> 4s backoff\nor poison pill"| DLT["payment-events.DLT\n(PaymentDltConsumer)"]
```

---

## Architecture Design (Days 4–9)

### Day 4 — Core Transactional Payment Engine
* **Programmatic `TransactionTemplate` (not `@Transactional` on `processPayment()`):** Keeps Redis idempotency checks outside the database transaction so duplicate retries return in `< 1 ms` without borrowing a HikariCP connection, and eliminates Spring AOP self-invocation bugs on internal helper methods.
* **Safe Duplicate Lock Handling:** Catches `DuplicateRequestException` separately before the generic `Exception` block so a concurrent `409 Conflict` never deletes another thread's active Redis lock.
* **Deadlock-Free Account Locking:** Compares UUIDs lexicographically (`sourceAccountId.compareTo(destinationAccountId) < 0`) before issuing `SELECT ... FOR UPDATE` (`PESSIMISTIC_WRITE`), ensuring a consistent global lock order across all opposing transfers and refunds.
* **Single ACID Commit & Financial Math:** Atomically updates `accounts` (guarded by `CHECK (balance >= 0)`), inserts `payment_transactions` (`UNIQUE(idempotency_key)`), appends 2 `ledger_entries` (`DEBIT`/`CREDIT`), and writes a `PAYMENT_COMPLETED` row to `outbox_events`. Uses `BigDecimal` mapped to `NUMERIC(19,4)` with `.compareTo(...)` (never `double` or `.equals()`). `Account` IDs are assigned explicitly by `DataSeeder`, while `PaymentTransaction`, `LedgerEntry`, and `OutboxEvent` use `@GeneratedValue(strategy = GenerationType.UUID)`.

### Day 5 — Transactional Outbox Relay & Kafka Publisher
* **Horizontal Polling (`FOR UPDATE SKIP LOCKED`):** `OutboxPublisherService` claims pending outbox rows without blocking concurrent instances or double-publishing across pollers.
* **Decoupled `aggregate_id` (No Foreign Key):** Allows polymorphic reuse across future aggregate types (`ACCOUNT`, `REFUND`), independent retention (short outbox purge vs. long-term transaction compliance), and avoids `FOR KEY SHARE` locks on `payment_transactions` during inserts.
* **Ordered Publishing & Broker Ack:** Publishes to `payment-events` (3 partitions) keyed by `aggregateId` (`transactionId`) so lifecycle events for one payment stay ordered on the same partition. Waits synchronously for broker confirmation (`.get(5, TimeUnit.SECONDS)`) with `acks=all` and `enable.idempotence=true` before marking the outbox row `PUBLISHED`.
* **Bounded Retries & At-Least-Once Semantics:** Caps publish retries at `MAX_RETRIES = 5` (marking persistent failures `FAILED` so healthy events keep flowing). Distinct Kafka consumer groups (`ledger-audit-group`, `webhook-delivery-group`, `payment-dlt-monitor-group`) process events independently; downstream consumers handle at-least-once duplicates idempotently.

### Day 6 — SHA-256 Payload Fingerprinting & Cursor-Paginated Ledger API
* **Write-Path Hardening (`IdempotencyService.computePayloadHash`):**
  * Normalizes request fields (`amount.stripTrailingZeros().toPlainString()`, `currency.trim().toUpperCase()`, `webhookUrl.trim()`), joins them with `"|"`, and hashes via Java `MessageDigest` (`SHA-256`) + `HexFormat` into a 64-character lowercase hex digest.
  * Keeps the Redis key tied strictly to `idempotency:payment:<key>` so key reuse with altered amounts collides on the same entry:
    * **In-flight (`5 min` TTL):** `"IN_PROGRESS:<64-char-sha256>"`
    * **Completed (`24 hr` TTL):** JSON `CachedIdempotencyRecord(payloadHash, response)`
  * Outcomes: new key → `201 Created`; matching retry → cached `201 Created`; concurrent matching duplicate → `409 Conflict`; altered payload (in-flight or post-completion) → `IdempotencyPayloadMismatchException` (`422 Unprocessable Content`); DB rollback → `releaseLock(idempotencyKey)` so the client can fix funds and retry with the same key.
* **Read-Path Scale (`GET /api/v1/accounts/{accountId}/ledger`):**
  * Backed by composite B-tree index `idx_ledger_entries_account_cursor` on `(account_id, created_at DESC, id DESC)` with `id DESC` as a deterministic tie-breaker for same-timestamp entries.
  * `LedgerQueryService` checks `accountRepository.existsById(accountId)` first (`404 Not Found` for invalid IDs vs. `200 OK` with empty `items: []` for valid accounts with no transactions).
  * Clamps `limit` to `1`–`100` (default `20`), fetches **`limit + 1`** rows to determine `hasMore` without `SELECT COUNT(*)`, paginates with PostgreSQL row-value comparison `(created_at, id) < (:cursorCreatedAt, :cursorId)`, and returns an opaque URL-safe Base64 cursor (`Base64.getUrlEncoder().withoutPadding()` encoding `createdAt.toInstant() + "|" + id`). Invalid cursors throw `IllegalArgumentException` (`400 Bad Request`).

### Day 7 — HMAC-SHA256 Timestamped Webhooks, Retries & DLT
* **End-to-End Flow:** `OutboxPublisherService` wraps each message in a `ProducerRecord` with UTF-8 header `X-Event-Id` (`outbox_events.id`) → `payment-events` → `WebhookDispatcherConsumer` (`webhook-delivery-group`) → `ConsumerDeduplicationService` → `WebhookSignatureService` → `RestClient` HTTP POST → on failure, release Redis lock → `DefaultErrorHandler` (`1s → 2s → 4s`) → `DeadLetterPublishingRecoverer` → `payment-events.DLT` → `PaymentDltConsumer`.
* **3-State Redis Deduplication (`ConsumerDeduplicationService`):** Tracks `dedup:{consumerGroup}:{eventId}` returning `CLAIMED`, `ALREADY_PROCESSED`, or `IN_PROGRESS` (`5-min` `PROCESSING` TTL, `7-day` `COMPLETED` TTL, expiry reclaim, and `release()` on HTTP failure). Scoping by `consumerGroup` keeps groups independent, and scoping by `eventId` prevents `PAYMENT_REFUNDED` from colliding with `PAYMENT_COMPLETED`.
* **HMAC-SHA256 Signing (`WebhookSignatureService`):** Signs `timestamp + "." + rawPayload` with `app.webhook.signing-secret` (`sha256=...`) to authenticate payloads and defend against replay attacks. Creates a fresh `Mac` instance per call for thread safety.
* **Kafka Timeout & Poison-Pill Protection:** `WebhookDispatcherConsumer` parses minimal JSON (`WebhookEnvelope`) *before* claiming Redis, throws `IllegalArgumentException` on malformed JSON, resolves `eventId` (header → body → `key:eventType`), and enforces `3s` connect / `5s` read timeouts. With `spring.kafka.consumer.max-poll-records=5`, worst-case batch duration (`5 × ~39s = ~195s`) stays under Kafka's typical `300s` `max.poll.interval.ms`.
* **Retries & Safe DLT Consumer:** `KafkaTopicConfig` auto-creates `payment-events.DLT` (3 partitions, 1 replica locally). `KafkaErrorHandlerConfig` configures `DefaultErrorHandler` with `ExponentialBackOff` (`1s → 2s → 4s`, 7s sleep cap = 4 attempts), `DeadLetterPublishingRecoverer` preserving partition index, and `addNotRetryableExceptions(IllegalArgumentException.class)` to fast-fail poison pills. `PaymentDltConsumer` (`payment-dlt-monitor-group`) decodes `DLT_*` metadata headers (UTF-8 + `ByteBuffer`) inside a local `try-catch` to prevent infinite DLT loops.

### Day 8 — Ledger Immutability, Reconciliation & Locked Full Refunds
* **Database-Level Immutability:** Row-level PL/pgSQL trigger `trg_ledger_entries_immutable` (`prevent_ledger_entry_modification()`) blocks `UPDATE` and `DELETE` on `ledger_entries` regardless of caller.
* **Reconciliation Queries (`reconciliation_checks.sql`):** Verifies both per-account `stored_balance` vs. `ledger_balance` (`drift`) and global `total_credits` vs. `total_debits` (`net_difference`, expected `0.0000`).
* **Full Refunds (`POST /api/v1/payments/{id}/refund`):** Locks `payment_transactions` first via `findByIdForUpdate` (`@Lock(LockModeType.PESSIMISTIC_WRITE)`), rejects non-`COMPLETED` statuses (`IllegalStateException` → RFC 7807 `409 Conflict`), locks both accounts in sorted UUID order, checks receiver balance, reverses balances, appends 2 compensating `DEBIT`/`CREDIT` rows (preserving history), sets status to `REFUNDED` (`tx.setUpdatedAt(now)`), and writes `PAYMENT_REFUNDED` to `outbox_events` using the same `aggregate_id` (`tx.id`, preserving Kafka ordering) and a brand-new `outbox_events.id` (distinct `X-Event-Id` for webhooks).

### Day 9 — Concurrency & Deadlock Testing
* **k6 HTTP Layer (`10` VUs):** Matches typical default HikariCP pool size (`10`) to saturate database connections without triggering Windows ephemeral port exhaustion.
* **JUnit 5 JVM Layer (`PaymentConcurrencyIntegrationTest`):** Annotated with `@SpringBootTest` and `@Tag("integration")`. Runs without `@Transactional` (so worker threads see committed rows) and seeds fresh random UUID accounts via `JdbcTemplate` (respecting `trg_ledger_entries_immutable` with no `DELETE` cleanup). Uses `ExecutorService` + 3 `CountDownLatch` gates (`ready`, `start`, `done`) + `AtomicInteger` + `CopyOnWriteArrayList`.

---

## API Reference

Base URL (local): `http://127.0.0.1:8081`

| Method & Path | Headers / Query Params | Request Body | Responses |
| :--- | :--- | :--- | :--- |
| **`POST /api/v1/payments`** | Header: `Idempotency-Key` | `{ "sourceAccountId": "uuid", "destinationAccountId": "uuid", "amount": 25.00, "currency": "INR", "webhookUrl": "optional" }` | `201 Created` (new or matching idempotent replay) · `409 Conflict` (same key `IN_PROGRESS`) · `422 Unprocessable Content` (SHA-256 payload mismatch or business rule failure) |
| **`GET /api/v1/accounts/{accountId}/ledger`** | Query: `limit` (`1`–`100`, default `20`), `cursor` (optional URL-safe Base64) | — | `200 OK` `{ "items": [...], "nextCursor": "...", "hasMore": true }` · `400 Bad Request` (invalid cursor) · `404 Not Found` (unknown account) |
| **`POST /api/v1/payments/{id}/refund`** | — | — | `200 OK` (full refund completed) · `409 Conflict` (`ProblemDetail`, already `REFUNDED` / not `COMPLETED`) · `404 Not Found` (`ProblemDetail`, unknown transaction) |

---

## Key Configuration & SQL Assets

* **Application properties (`application.properties`):** `app.webhook.signing-secret`, `app.kafka.payment-events-dlt-topic=payment-events.DLT`, `spring.kafka.consumer.max-poll-records=5`.
* **`src/main/resources/sql/immutability_and_reconciliation.sql`:** Defines `prevent_ledger_entry_modification()` and `trg_ledger_entries_immutable` (`BEFORE UPDATE OR DELETE`).
* **`src/main/resources/sql/reconciliation_checks.sql`:** Per-account balance drift and global double-entry credit/debit verification.
* **Composite Cursor Index (`schema.sql`):** `CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_cursor ON ledger_entries (account_id, created_at DESC, id DESC);`

---

## Local Setup & Running Tests (PowerShell)

### Prerequisites
* Docker Desktop (running PostgreSQL container `payment-postgres` with database `payment_ledger_db` and user `payment_user`, plus Redis and Kafka)
* JDK matching the Maven project configuration
* k6 CLI (for HTTP concurrency scripts)

### 1. Start Infrastructure & App

```powershell
docker ps --format "table {{.Names}}\t{{.Status}}"

# Apply immutability trigger on a fresh database
Get-Content src\main\resources\sql\immutability_and_reconciliation.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db

.\mvnw spring-boot:run
```

> Confirm `schema.sql` includes `'REFUNDED'` in `payment_transactions_status_check` when initializing a fresh database.

### 2. Run Unit Tests, Integration Tests & k6

```powershell
# Fast offline unit tests (16 JUnit 5 + Mockito tests, excludes @Tag("integration"))
.\mvnw test "-DexcludedGroups=integration"

# Concurrency integration tests (stop standalone spring-boot:run first for clean logs)
.\mvnw test -Dtest=PaymentConcurrencyIntegrationTest

# HTTP concurrency tests (keep spring-boot:run active on port 8081)
k6 run k6\concurrent_refund_test.js
k6 run k6\abba_deadlock_test.js

# Verify double-entry reconciliation in PostgreSQL
Get-Content src\main\resources\sql\reconciliation_checks.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db
```

---

## Verified Test Results

### Unit & Integration Test Suite (**18 JUnit 5 Tests Passing**)

| Test Class | Type | Count | What It Verifies |
| :--- | :--- | :---: | :--- |
| **`ConsumerDeduplicationServiceTest`** | Unit (Mockito) | `6` | 3 dedup states (`CLAIMED`, `ALREADY_PROCESSED`, `IN_PROGRESS`), expiry reclaim race, lock safety |
| **`WebhookSignatureServiceTest`** | Unit (Mockito) | `4` | HMAC-SHA256 `timestamp.payload` signing and tamper detection |
| **`WebhookDispatcherConsumerTest`** | Unit (Mockito) | `6` | `X-Event-Id` fallback order, poison-pill check before Redis, `verify(..., never()).release(...)` on `IN_PROGRESS` |
| **`PaymentConcurrencyIntegrationTest`** | Integration (`@SpringBootTest`) | `2` | 10-thread `CountDownLatch` refund race + 10-thread × 3-round AB-BA transfers (`30` transfers); `BUILD SUCCESS` in `21.206 s` |

### End-to-End Verification Highlights (Days 7–9)

| Milestone | Verification | Actual Result |
| :--- | :--- | :--- |
| **Day 7 — Webhook Retries & DLT** | Live Kafka + failing HTTP receiver logs | Redis lock released on failure; exponential backoff observed at `~1.1s → ~2.0s → ~4.1s`; message routed and decoded by `PaymentDltConsumer` in `payment-events.DLT` (`partition=1, offset=3`) |
| **Day 8 — Refund & Reconciliation** | `txId: be467ed9-73d3-44d8-84b6-2c8c61fbc486` | `4` `ledger_entries` rows (`50.0000` original + reversal); `2` `PUBLISHED` outbox rows (same `aggregate_id`, distinct `id`s); `total_credits = 1150.0000`, `total_debits = 1150.0000`, `net_difference = 0.0000` *(Rahul's `10000.0000` drift is from initial direct seed without a treasury ledger entry)* |
| **Day 9 — k6 Double-Refund Race** | `10` VUs × `1` iter on `txId: 53aa1e66-78ad-436b-aab5-6a2e9781cfac` (`25.00 INR`) | `refund_200_ok = 1`, `refund_409_conflict = 9`, `refund_unexpected = 0` (`10/10` checks passed; burst `0.1s`, total `1.8s`; `iteration_duration` avg `105.64ms`) |
| **Day 9 — k6 AB-BA Opposing Transfers** | `10` VUs × `2` iters (`10` A-to-B + `10` B-to-A, `10.00 INR`, unique `Idempotency-Key`) | `transfer_ok = 20`, `transfer_unexpected = 0` (`20/20` checks, `0.00%` failed; `0.8s`, `25.81 req/s`; `http_req_duration` avg `303.47ms`, p95 `518.38ms`, max `547.17ms`) |

> **Note on k6 output:** `concurrent_refund_test.js` reports `http_req_failed: 81.81% (9 out of 11)` because k6 treats HTTP `409 Conflict` as a failed status by default. Those 9 `409`s are the intended lock rejection behavior, validated through custom `Counter` thresholds.

---

## Real Issues Caught & Resolved (Days 8–9)

* **Hibernate 7 `StaleObjectStateException` on new inserts:** Manually setting `.id(UUID.randomUUID())` caused Spring Data JPA to treat new `LedgerEntry`/`OutboxEvent` objects as detached entities and call `merge()` instead of `persist()`. Removing manual UUID assignment let `@GeneratedValue(strategy = GenerationType.UUID)` persist normally.
* **`created_at` `NOT NULL` violation (`SQLState 23502`):** Hibernate explicitly included `created_at = null` in the `INSERT`, overriding PostgreSQL's `DEFAULT CURRENT_TIMESTAMP`. Fixed by setting `.createdAt(now)` explicitly.
* **Status `CHECK` constraint (`SQLState 23514`):** `payment_transactions_status_check` rejected `'REFUNDED'` until updated via `ALTER TABLE`.
* **Route mismatch (`404`):** `@PostMapping("/{id}/refund")` under class-level `@RequestMapping("/api/v1")` registered `/api/v1/{id}/refund`; corrected to `@PostMapping("/payments/{id}/refund")`.
* **Duplicate refund returning `500` instead of `409`:** Mapped `IllegalStateException` to RFC 7807 `409 Conflict` (and `IllegalArgumentException` to `404 Not Found`) in `GlobalExceptionHandler`.
* **Windows ephemeral port exhaustion (`BindException`):** Diagnosed `18,017` `TIME_WAIT` sockets (PID `0`) exhausting a `16,384` dynamic port range (`49152`–`65535`) against Docker Postgres.
* **Integration test fixes:** Updated `PaymentResponse` ID accessor (line 54), aligned seeded `account_type` values with `accounts_account_type_check`, and bound `outbox_events.aggregate_id` as `UUID` (`txId`) instead of `String` (`txId.toString()`).

---

## Known Gaps & Future Enhancements

* **Remaining Day 7 live smoke checks:** Run the full `200 OK` webhook receiver check, inspect Redis key state after HTTP failure, and execute poison-pill (malformed JSON) and duplicate-event E2E smoke checks.
* **Idempotency DB fallback:** Wire `findByIdempotencyKey` into `PaymentService.processPayment` when Redis keys miss or expire.
* **Stricter ledger security:** Add a statement-level `BEFORE TRUNCATE` trigger on `ledger_entries` (row-level triggers do not fire on `TRUNCATE`) and revoke `UPDATE`/`DELETE`/`TRUNCATE` privileges from the app DB user.
* **UUIDv7 & treasury entries:** Consider time-ordered UUIDv7 for high-volume B-tree locality and seed opening balances via a `SYSTEM` treasury account for `0.0000` per-account drift across all accounts.
* **Webhook verification for refunds:** Test `PAYMENT_REFUNDED` delivery with live and failing `webhookUrl` targets to verify DLT routing on refund events.
* **Partial refunds:** Add a `refunds` table with independent `idempotency_key` and `amount` validated against parent payment total.
* **Observability, Migrations & CI:** Spring Boot Actuator/Micrometer, MDC correlation IDs across HTTP/Outbox/Kafka/Webhook logs, DLT replay endpoint, Flyway migrations, OpenAPI/Swagger, app `Dockerfile` + full `docker-compose.yml`, Testcontainers, and GitHub Actions CI.
* **Scale & Security:** JWT/API key auth, rate limiting, multi-currency FX ledger, and optional Debezium CDC replacing `FOR UPDATE SKIP LOCKED` polling at multi-thousand TPS.

# payment-ledger-engine

An event-driven double-entry payment and ledger backend built with **Java**, **Spring Boot 4.0.10**, **Hibernate 7**, **Jackson 3**, **PostgreSQL**, **Redis**, and **Apache Kafka (KRaft mode)**. Engineered around core fintech reliability patterns: tamper-proof SHA-256 idempotency, programmatic transaction boundaries, deadlock-safe pessimistic locking, append-only ledger immutability, cursor-paginated statements, transactional outbox publishing, HMAC-SHA256 timestamped webhooks with retries and dead-letter handling, and automated verification with **JUnit 5**, **Mockito**, and **k6**.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Backend & HTTP** | Java, Spring Boot `4.0.10`, Hibernate `7`, Jackson 3 (`tools.jackson.*`), Spring Data JPA, `TransactionTemplate`, `JdbcTemplate`, `RestClient` |
| **Database** | PostgreSQL (`NUMERIC(19,4)`, PL/pgSQL triggers, composite B-tree keyset index, `FOR UPDATE SKIP LOCKED`, explicit `schema.sql` with `ddl-auto=validate`) |
| **Idempotency & Dedup** | Redis (`StringRedisTemplate`, atomic `SET NX EX`, SHA-256 payload fingerprinting, 3-state consumer deduplication) |
| **Messaging & Webhooks** | Apache Kafka in KRaft mode (`acks=all`, `enable.idempotence=true`, 3 partitions + `.DLT`), Transactional Outbox Pattern, HMAC-SHA256 signed HTTP webhooks |
| **Testing** | JUnit 5, Mockito (**16** unit tests), `@SpringBootTest` + `CountDownLatch` (**2** integration tests), k6 (HTTP concurrency scripts) |
| **Local Infra** | Docker / Docker Compose (PostgreSQL, Redis, Kafka), Maven Wrapper (`mvnw`) |

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client / k6"] -->|"POST /payments\nPOST /payments/{id}/refund"| API["Spring Boot REST API\n(port 8081)"]
    Client -->|"GET /accounts/{id}/ledger"| ReadAPI["LedgerQueryService\n(Keyset Cursor)"]
    API -->|"1. SHA-256 fingerprint\n& atomic SET NX EX"| Redis["Redis"]
    API -->|"2. TransactionTemplate\n(sorted UUID FOR UPDATE)"| PG[("PostgreSQL\naccounts / payment_transactions\nledger_entries / outbox_events")]
    ReadAPI -->|"idx_ledger_entries_account_cursor\n(limit + 1 probe)"| PG
    PG -.->|"OutboxPublisherService\n(FOR UPDATE SKIP LOCKED)"| Kafka["Kafka: payment-events\n(KRaft, 3 partitions,\nkey=tx.id, X-Event-Id)"]
    Kafka --> Audit["ledger-audit-group"]
    Kafka --> WH["WebhookDispatcherConsumer\n(webhook-delivery-group)"]
    WH <-->|"3-state dedup\nCLAIMED / DONE / IN_PROGRESS"| Redis
    WH -->|"HMAC-SHA256\n(3s connect / 5s read)"| Merchant["Merchant Endpoint"]
    WH -.->|"1s -> 2s -> 4s backoff\nor poison pill"| DLT["payment-events.DLT\n(PaymentDltConsumer)"]
```

---

## Core Architecture & Design Decisions

### 1. Schema, Financial Precision & Persistence
* **Explicit `schema.sql` + `ddl-auto=validate`:** Database schema, composite indexes, and `CHECK` constraints (`balance >= 0`, `amount > 0`) are managed directly in SQL rather than Hibernate `ddl-auto=update`. Startup fails fast if Java entities drift from PostgreSQL columns.
* **Exact Decimal Math (`BigDecimal` + `NUMERIC(19, 4)`):** Avoids binary floating-point rounding drift (`double`/`float`). Monetary comparisons use `.compareTo(...)` rather than `.equals()`, since `BigDecimal.equals()` checks scale as well as value.
* **Dual Balance Model (`accounts.balance` + `ledger_entries`):**
  * `ledger_entries` is the append-only source of truth (`DEBIT`/`CREDIT`, no `updated_at`, no `@Setter`, all columns `updatable = false`). A row-level PL/pgSQL trigger (`trg_ledger_entries_immutable`) blocks `UPDATE` and `DELETE` from any caller, including direct SQL.
  * `accounts.balance` serves fast balance checks on the hot payment path without running `SUM()` over historical rows. Reconciliation SQL periodically validates both per-account drift and global credit/debit parity.
* **Decoupled Entity Design:** `LedgerEntry` stores raw `UUID` fields instead of `@ManyToOne` mappings to avoid lazy-initialization pitfalls, N+1 serialization issues, and unnecessary ORM dirty checking while preserving PostgreSQL foreign keys. `Account` retains `@Version` for low-contention metadata updates alongside `PESSIMISTIC_WRITE` for balance mutations.
* **Primary Key Strategy:** `PaymentTransaction`, `LedgerEntry`, and `OutboxEvent` use `@GeneratedValue(strategy = GenerationType.UUID)` for Hibernate 7 inserts, whereas `Account` uses application-assigned UUIDs seeded deterministically by `DataSeeder` (`CommandLineRunner`, creating `USER_WALLET` `11111111-1111-1111-1111-111111111111` at `10000.00` and `MERCHANT` `22222222-2222-2222-2222-222222222222` at `0.00` when `accountRepository.count() == 0`).
* **UUID Trade-Off:** Random UUIDv4 avoids ID enumeration and central sequence contention, at the cost of scattered B-tree inserts at extreme scale (time-ordered UUIDv7 is noted in the roadmap).

### 2. API Contracts, Idempotency & Payload Fingerprinting
* **Immutable DTOs & Validation:** `PaymentRequest` and `PaymentResponse` are Java `record`s enforcing boundary validation (`@NotNull`, `@DecimalMin("0.01")`, `@NotBlank`, `@Size(min = 3, max = 3)`) without exposing JPA entities or `@Version` fields. Errors return Spring RFC 7807 `ProblemDetail` payloads.
* **Jackson 3 & `StringRedisTemplate`:** Built for Spring Boot 4's Jackson 3 package layout (`tools.jackson.databind.ObjectMapper`, `JacksonException`). Cached receipts are stored as plain JSON rather than default Java serialization for human readability in `redis-cli` and cross-service compatibility.
* **Two-Layer Idempotency Defense:**
  * **Layer 1 — Redis (`SET NX EX`):** Atomic `setIfAbsent` in Redis's single-threaded event loop stops concurrent retries in `< 1 ms` before they touch a PostgreSQL connection, avoiding `GET`-then-`SET` race conditions.
  * **Layer 2 — PostgreSQL (`UNIQUE(idempotency_key)`):** Storage-engine safety net on `payment_transactions` if Redis restarts, evicts keys, or a retry arrives after TTL expiry.
* **SHA-256 Request Payload Fingerprinting (`IdempotencyService.computePayloadHash`):**
  * Normalizes fields (`amount.stripTrailingZeros().toPlainString()`, `currency.trim().toUpperCase()`, `webhookUrl.trim()`), joins them with `"|"`, and hashes with Java `MessageDigest` (`SHA-256`) + `HexFormat` into a 64-character lowercase hex digest.
  * Keeps the Redis key tied strictly to `idempotency:payment:<key>` so reusing a key with a modified payload collides on the same entry:
    * **In-flight (`5 min` TTL):** `"IN_PROGRESS:<64-char-sha256>"`
    * **Completed (`24 hr` TTL):** JSON `CachedIdempotencyRecord(payloadHash, response)`
  * **Outcomes:** New key → `201 Created`; matching retry → cached `201 Created`; concurrent matching duplicate → `409 Conflict` (`DuplicateRequestException`); altered payload (in-flight or post-completion) → `422 Unprocessable Content` (`IdempotencyPayloadMismatchException`); DB rollback before commit → `releaseLock(idempotencyKey)` so the client can fix funds and retry with the same key.
  * **Post-Commit Safety:** If `saveCompletedResponse` throws `JacksonException` after PostgreSQL has already committed, the error is logged rather than re-thrown so the client is not misled into treating a committed payment as failed.

### 3. Transactional Execution, Locking & Refunds
* **Programmatic `TransactionTemplate` (not outer `@Transactional`):** Keeps Redis idempotency checks outside the database transaction so duplicate retries avoid borrowing a HikariCP connection under default Spring Boot behavior, and avoids Spring AOP self-invocation silently bypassing `@Transactional` on internal helper methods.
* **Protecting In-Flight Locks:** `PaymentService.processPayment()` catches `DuplicateRequestException` separately before `Exception` so a rejected duplicate (`409 Conflict`) never deletes another thread's active Redis lock.
* **Deadlock-Free Pessimistic Locking:** Before issuing `SELECT ... FOR UPDATE` (`LockModeType.PESSIMISTIC_WRITE`), both accounts are sorted with `UUID.compareTo()` so every concurrent transfer and refund acquires row locks in a consistent global order—preventing circular AB-BA waits. Balance checks run strictly *after* acquiring row locks, and pessimistic locking is preferred over optimistic retries on high-contention merchant/settlement accounts.
* **Single ACID Commit:** Atomically updates `accounts`, inserts `payment_transactions` (`COMPLETED`), appends 2 balanced `ledger_entries` (`DEBIT`/`CREDIT`), and writes a `PAYMENT_COMPLETED` row to `outbox_events`—avoiding dual-write drift between PostgreSQL and Kafka.
* **Full Refunds (`POST /api/v1/payments/{id}/refund`):** Locks `payment_transactions` first via `findByIdForUpdate` (`PESSIMISTIC_WRITE`), rejects non-`COMPLETED` payments (`IllegalStateException` → `409 Conflict`), locks both accounts in sorted UUID order, checks receiver balance, reverses balances, appends 2 compensating `DEBIT`/`CREDIT` rows (preserving original entries), sets status to `REFUNDED` (`tx.setUpdatedAt(now)`), and writes a `PAYMENT_REFUNDED` outbox event reusing the parent `tx.id` as `aggregate_id` (Kafka ordering) with a new `outbox_events.id` (distinct webhook `X-Event-Id`).

### 4. Cursor-Paginated Ledger Queries
* **Endpoint:** `GET /api/v1/accounts/{accountId}/ledger?limit=<1..100>&cursor=<token>`
* **Composite B-Tree Index:** `idx_ledger_entries_account_cursor` on `(account_id, created_at DESC, id DESC)` keeps entries ordered newest-first with `id DESC` as a deterministic tie-breaker for same-timestamp rows.
* **Keyset Tuple Query & `limit + 1` Probe:** Uses PostgreSQL row-value comparison `(created_at, id) < (:cursorCreatedAt, :cursorId)` instead of `OFFSET` so deep pages remain fast and live writes do not shift rows across page boundaries. `limit` is clamped between `1` and `100` (default `20`), and querying `limit + 1` rows determines `hasMore` without a `SELECT COUNT(*)` scan.
* **Account Guard & Opaque Cursor:** `LedgerQueryService` checks `accountRepository.existsById(accountId)` first (`404 Not Found` for unknown IDs vs. `200 OK` with `items: []` for valid accounts with no entries). `nextCursor` encodes `createdAt.toInstant() + "|" + id` via `Base64.getUrlEncoder().withoutPadding()` (`400 Bad Request` on invalid cursors).

### 5. Transactional Outbox & Kafka Infrastructure
* **Kafka in KRaft Mode:** Configured with `KAFKA_PROCESS_ROLES='broker,controller'`, removing the ZooKeeper dependency (ZooKeeper was removed in Kafka 4.0) for simpler cluster metadata management.
* **Safe JSON Deserialization:** Restricts `spring.json.trusted.packages=com.payment.ledger.*` rather than `*` to avoid untrusted deserialization gadget risks.
* **Horizontal Polling (`FOR UPDATE SKIP LOCKED`):** `OutboxPublisherService` claims batches of `PENDING` outbox rows ordered by `created_at ASC` (backed by `idx_outbox_status_created`), allowing multiple instances to poll concurrently without blocking or double-publishing.
* **Decoupled `aggregate_id` (No Foreign Key):** Supports polymorphic reuse across future aggregate types (`ACCOUNT`, `REFUND`), independent retention windows (short outbox purge vs. long-term transaction compliance), and avoids `FOR KEY SHARE` locks on parent `payment_transactions` rows during inserts.
* **Ordering, Broker Ack & Poison-Pill Protection:** Publishes to `payment-events` (3 partitions) keyed by `aggregateId` (`transactionId`) so lifecycle events for one payment share a partition in order. Waits synchronously for broker confirmation (`.get(5, TimeUnit.SECONDS)`) with `acks=all` and `enable.idempotence=true` before marking the outbox row `PUBLISHED` (reducing loss risk after commit). Retries cap at `MAX_RETRIES = 5` before transitioning to `FAILED`.
* **At-Least-Once Semantics & Independent Consumer Groups:** `ledger-audit-group`, `webhook-delivery-group`, and `payment-dlt-monitor-group` each maintain independent offsets so a slow merchant endpoint does not stall audit logging or other consumers. Downstream consumers handle duplicate deliveries idempotently.

### 6. Webhook Delivery, Deduplication & Dead-Letter Handling
* **End-to-End Flow:** `OutboxPublisherService` wraps each payload in a `ProducerRecord` with UTF-8 header `X-Event-Id` (`outbox_events.id`) → `payment-events` → `WebhookDispatcherConsumer` → `ConsumerDeduplicationService` → `WebhookSignatureService` → `RestClient` HTTP POST → on failure, release Redis lock → `DefaultErrorHandler` (`1s → 2s → 4s`) → `DeadLetterPublishingRecoverer` → `payment-events.DLT` → `PaymentDltConsumer`.
* **3-State Redis Deduplication (`ConsumerDeduplicationService`):** Stores `dedup:{consumerGroup}:{eventId}` returning `CLAIMED`, `ALREADY_PROCESSED`, or `IN_PROGRESS` (`5-min` `PROCESSING` TTL, `7-day` `COMPLETED` TTL, expiry reclaim, and `release()` on HTTP failure). Scoping by `consumerGroup` isolates consumers, and scoping by `eventId` prevents `PAYMENT_REFUNDED` from colliding with `PAYMENT_COMPLETED`.
* **HMAC-SHA256 Timestamped Signing (`WebhookSignatureService`):** Signs `timestamp + "." + rawPayload` with `app.webhook.signing-secret` (`sha256=...`) so merchants can verify authenticity, detect tampering, and reject stale replay attempts. Creates a fresh `Mac` instance per call for thread safety.
* **Timeout & Rebalance Protection:** `WebhookDispatcherConsumer` parses minimal JSON (`WebhookEnvelope`) *before* claiming Redis, throws `IllegalArgumentException` on invalid JSON, resolves `eventId` (header → body → `key:eventType`), and enforces `3s` connect / `5s` read timeouts. With `spring.kafka.consumer.max-poll-records=5`, worst-case batch duration (`5 × ~39s = ~195s`) stays under Kafka's typical `300s` `max.poll.interval.ms`.
* **Retries & Loop-Safe DLT Consumer:** `KafkaTopicConfig` auto-creates `payment-events.DLT` (3 partitions, 1 replica locally). `KafkaErrorHandlerConfig` sets a global `DefaultErrorHandler` with `ExponentialBackOff` (`1s → 2s → 4s`, 7s sleep cap = 4 total attempts), `DeadLetterPublishingRecoverer` preserving partition index, and `addNotRetryableExceptions(IllegalArgumentException.class)` to fast-fail poison pills. `PaymentDltConsumer` decodes `DLT_*` headers (UTF-8 strings + `ByteBuffer` for binary int/long) inside a local `try-catch` to prevent infinite DLT loops.

---

## API Reference

Base URL (local): `http://127.0.0.1:8081`

| Method & Path | Headers / Query Params | Request Body | Responses |
| :--- | :--- | :--- | :--- |
| **`POST /api/v1/payments`** | Header: `Idempotency-Key` | `{ "sourceAccountId": "uuid", "destinationAccountId": "uuid", "amount": 25.00, "currency": "INR", "webhookUrl": "optional" }` | `201 Created` (new or matching idempotent replay) · `409 Conflict` (same key `IN_PROGRESS`) · `422 Unprocessable Content` (SHA-256 payload mismatch or business rule violation) |
| **`GET /api/v1/accounts/{accountId}/ledger`** | Query: `limit` (`1`–`100`, default `20`), `cursor` (optional URL-safe Base64) | — | `200 OK` `{ "items": [...], "nextCursor": "...", "hasMore": true }` · `400 Bad Request` (invalid cursor) · `404 Not Found` (unknown account) |
| **`POST /api/v1/payments/{id}/refund`** | — | — | `200 OK` (full refund completed) · `409 Conflict` (`ProblemDetail`, already `REFUNDED` or not `COMPLETED`) · `404 Not Found` (`ProblemDetail`, unknown transaction) |

---

## Key Configuration & SQL Files

* **Application properties (`application.properties`):** `spring.jpa.hibernate.ddl-auto=validate`, `spring.kafka.producer.acks=all`, `enable.idempotence=true`, `spring.json.trusted.packages=com.payment.ledger.*`, `spring.kafka.consumer.max-poll-records=5`, `app.webhook.signing-secret`, `app.kafka.payment-events-dlt-topic=payment-events.DLT`.
* **`src/main/resources/schema.sql`:** Core table DDL, `CHECK` constraints, `idx_outbox_status_created`, and `idx_ledger_entries_account_cursor`.
* **`src/main/resources/sql/immutability_and_reconciliation.sql`:** Defines `prevent_ledger_entry_modification()` and attaches `trg_ledger_entries_immutable` (`BEFORE UPDATE OR DELETE`) to `ledger_entries`.
* **`src/main/resources/sql/reconciliation_checks.sql`:** Per-account `stored_balance` vs. `ledger_balance` drift check and global `total_credits` vs. `total_debits` (`net_difference`) check.

---

## Local Setup & Running Tests (PowerShell)

### Prerequisites
* Docker Desktop (PostgreSQL container `payment-postgres` with DB `payment_ledger_db` and user `payment_user`, Redis, and Kafka in KRaft mode)
* JDK matching the project's Maven configuration
* k6 CLI (for HTTP concurrency scripts)

### 1. Start Infrastructure & Application

```powershell
# Verify running containers
docker ps --format "table {{.Names}}\t{{.Status}}"

# Apply ledger immutability trigger on a fresh database
Get-Content src\main\resources\sql\immutability_and_reconciliation.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db

# Start Spring Boot locally on port 8081
.\mvnw spring-boot:run
```

> Confirm `schema.sql` includes `'REFUNDED'` in `payment_transactions_status_check` when initializing a fresh database.

### 2. Run Unit Tests, Integration Tests & k6

```powershell
# Fast offline unit tests (16 JUnit 5 + Mockito tests; skips @Tag("integration"))
.\mvnw test "-DexcludedGroups=integration"

# Concurrency integration tests (stop standalone spring-boot:run first for clean logs)
.\mvnw test -Dtest=PaymentConcurrencyIntegrationTest

# HTTP concurrency tests (keep spring-boot:run active on port 8081)
k6 run k6\concurrent_refund_test.js
k6 run k6\abba_deadlock_test.js

# Run double-entry reconciliation SQL checks
Get-Content src\main\resources\sql\reconciliation_checks.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db
```

---

## Verification & Test Results

### Automated JUnit 5 Suite (**18 Tests Passing**)

| Test Class | Type | Count | What It Verifies |
| :--- | :--- | :---: | :--- |
| **`ConsumerDeduplicationServiceTest`** | Unit (Mockito) | `6` | 3 dedup states (`CLAIMED`, `ALREADY_PROCESSED`, `IN_PROGRESS`), expiry reclaim race, lock safety |
| **`WebhookSignatureServiceTest`** | Unit (Mockito) | `4` | HMAC-SHA256 `timestamp.payload` signing and tamper detection |
| **`WebhookDispatcherConsumerTest`** | Unit (Mockito) | `6` | `X-Event-Id` fallback order, poison-pill check before Redis, `verify(..., never()).release(...)` on `IN_PROGRESS` |
| **`PaymentConcurrencyIntegrationTest`** | Integration (`@SpringBootTest`, `@Tag("integration")`) | `2` | `CountDownLatch` 10-thread refund race (`50.00 INR`) + 10-thread × 3-round AB-BA transfers (`30` transfers, `10.00 INR`). `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0` (`BUILD SUCCESS` in `21.206 s`) |

> `PaymentConcurrencyIntegrationTest` omits `@Transactional` so worker threads see committed accounts, and seeds fresh random UUID accounts via `JdbcTemplate` so tests stay isolated without issuing `DELETE` against the immutable `ledger_entries` table.

### Concurrency, Webhook & Reconciliation Proof

| Scenario | Execution Details | Actual Result |
| :--- | :--- | :--- |
| **k6 Double-Refund Race (`concurrent_refund_test.js`)** | `10` VUs × `1` iter on `txId: 53aa1e66-78ad-436b-aab5-6a2e9781cfac` (`25.00 INR`) | `refund_200_ok = 1`, `refund_409_conflict = 9`, `refund_unexpected = 0` (`10/10` checks passed; burst `0.1s`, total `1.8s`; `iteration_duration` avg `105.64ms`) |
| **k6 AB-BA Opposing Transfers (`abba_deadlock_test.js`)** | `10` VUs × `2` iters (`10` A-to-B + `10` B-to-A, `10.00 INR`, unique `Idempotency-Key` per call) | `transfer_ok = 20`, `transfer_unexpected = 0` (`20/20` checks, `0.00%` failed; `0.8s`, `25.81 req/s`; `http_req_duration` avg `303.47ms`, p95 `518.38ms`, max `547.17ms`) |
| **Live Webhook Retries & DLT Routing** | Failing HTTP receiver with Kafka consumer logs | Redis lock released on failure; exponential backoff observed at `~1.1s → ~2.0s → ~4.1s`; routed and decoded by `PaymentDltConsumer` in `payment-events.DLT` (`partition=1, offset=3`) |
| **Refund Ledger & Reconciliation (`txId: be467ed9-73d3-44d8-84b6-2c8c61fbc486`)** | `reconciliation_checks.sql` + table inspection | `4` `ledger_entries` rows (`50.0000` original + reversal); `2` `PUBLISHED` outbox rows (same `aggregate_id`, distinct `id`s); `total_credits = 1150.0000`, `total_debits = 1150.0000`, `net_difference = 0.0000` *(initial seeded wallet shows `10000.0000` drift because `DataSeeder` inserts its opening balance without a treasury ledger entry)* |

> **Note on k6 output:** `concurrent_refund_test.js` reports `http_req_failed: 81.81% (9 out of 11)` because k6 counts HTTP `409 Conflict` as a failed request by default. Those 9 `409` responses are the intended lock rejection behavior, validated via custom `Counter` thresholds (`refund_200_ok == 1`, `refund_409_conflict == 9`, `refund_unexpected == 0`). Keeping k6 at `10` VUs saturates Spring Boot's typical default HikariCP pool size (`10`) without spiking Windows ephemeral port usage.

---

## Key Issues Investigated & Resolved

* **Hibernate 7 `StaleObjectStateException` on new inserts:** Manually calling `.id(UUID.randomUUID())` caused Spring Data JPA to treat brand-new `LedgerEntry`/`OutboxEvent` rows as detached entities and invoke `merge()` instead of `persist()`. Removing manual UUID assignment let `@GeneratedValue(strategy = GenerationType.UUID)` persist normally.
* **`created_at` `NOT NULL` violation (`SQLState 23502`):** Hibernate explicitly sent `created_at = null` in the `INSERT`, overriding PostgreSQL's `DEFAULT CURRENT_TIMESTAMP`. Fixed by setting `.createdAt(now)` explicitly in Java.
* **Status `CHECK` constraint (`SQLState 23514`):** `payment_transactions_status_check` rejected `'REFUNDED'` until updated via `ALTER TABLE`.
* **Controller route mapping (`404`):** `@PostMapping("/{id}/refund")` under class-level `@RequestMapping("/api/v1")` registered `/api/v1/{id}/refund`; updated to `@PostMapping("/payments/{id}/refund")`.
* **Duplicate refund returning `500` instead of `409`:** Mapped `IllegalStateException` to RFC 7807 `409 Conflict` (and missing refund IDs to `404 Not Found`) in `GlobalExceptionHandler`.
* **Windows ephemeral port exhaustion (`BindException`):** Diagnosed `18,017` `TIME_WAIT` sockets (PID `0`) exhausting a `16,384` dynamic port range (`49152`–`65535`) against Docker Postgres.
* **Integration test query & constraint fixes:** Matched the actual `PaymentResponse` ID accessor (line 54), aligned seeded `account_type` values with `accounts_account_type_check`, and bound `outbox_events.aggregate_id` as `UUID` (`txId`) rather than `String` (`txId.toString()`).

---

## Known Gaps & Future Enhancements

* **Remaining live webhook smoke checks:** Complete the full `200 OK` webhook receiver check, inspect Redis key state after HTTP failure, and run poison-pill (malformed JSON) and duplicate-event E2E smoke checks.
* **PostgreSQL idempotency fallback on Redis miss:** Wire `findByIdempotencyKey` into `PaymentService.processPayment` when Redis keys miss or expire.
* **Stricter ledger permissions:** Add a statement-level `BEFORE TRUNCATE` trigger on `ledger_entries` (row-level triggers do not fire on `TRUNCATE`) and revoke `UPDATE`, `DELETE`, and `TRUNCATE` privileges from the app database user.
* **UUIDv7 & treasury opening entries:** Adopt time-ordered UUIDv7 for better B-tree write locality at scale, and fund seeded/test accounts via a `SYSTEM` treasury account so per-account drift reads `0.0000` across all accounts.
* **Webhook verification for refunds:** Test `PAYMENT_REFUNDED` delivery with live and failing `webhookUrl` targets to verify DLT routing on refund events.
* **Partial refunds:** Add a dedicated `refunds` table with independent `idempotency_key` and `amount` validated against the parent payment total.
* **Observability, Migrations & CI:** Spring Boot Actuator/Micrometer metrics, MDC correlation IDs across HTTP/Outbox/Kafka/Webhook logs, DLT replay endpoint, Flyway migrations, OpenAPI/Swagger, app `Dockerfile` + full `docker-compose.yml`, Testcontainers, and GitHub Actions CI.
* **Security & Scale:** JWT/API key auth, rate limiting, multi-currency FX ledger, and optional Debezium CDC (tailing PostgreSQL's WAL) replacing `FOR UPDATE SKIP LOCKED` polling at multi-thousand TPS.

# payment-ledger-engine

An event-driven double-entry payment and ledger backend built with **Java**, **Spring Boot 4.0.10**, **Hibernate 7**, **PostgreSQL**, **Redis**, and **Apache Kafka**. Designed to model core fintech correctness guarantees: idempotent payment ingestion, append-only ledger immutability, deadlock-safe row locking, full refunds with compensating entries, transactional outbox publishing, and concurrency verification with **k6** and **JUnit 5**.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Backend** | Java, Spring Boot `4.0.10`, Hibernate `7`, Spring Data JPA, `JdbcTemplate` |
| **Database** | PostgreSQL (`accounts`, `payment_transactions`, `ledger_entries`, `outbox_events`), PL/pgSQL triggers |
| **Idempotency / Dedup** | Redis |
| **Messaging & Delivery** | Apache Kafka, Transactional Outbox Pattern, HMAC-signed HTTP webhooks, Dead-Letter Topic (`payment-events.DLT`) |
| **Testing** | k6 (HTTP concurrency tests), JUnit 5 (`@SpringBootTest`, `@Tag("integration")`, `CountDownLatch`) |
| **Local Infra** | Docker (PostgreSQL, Redis, Kafka), Maven Wrapper (`mvnw`) |

---

## Architecture Flow

```mermaid
flowchart LR
    Client["Client / k6"] --> API["Spring Boot REST API\n(port 8081)"]
    API --> Redis["Redis\nIdempotency Gatekeeper"]
    API --> PG[("PostgreSQL\naccounts / payment_transactions\nledger_entries / outbox_events")]
    PG -.->|"Outbox polling (SKIP LOCKED)"| Kafka["Apache Kafka\n(keyed by tx.id)"]
    Kafka --> Webhook["Webhook Dispatcher\n(HMAC-signed + retries)"]
    Webhook -.->|"Retries exhausted"| DLT["Dead-Letter Topic\npayment-events.DLT"]
```

### Key Correctness Flows

1. **Idempotent Payment (`POST /api/v1/payments`)** — Checks the `Idempotency-Key` header in Redis before executing inside a single database transaction: locks accounts in sorted UUID order, debits/credits balances, records balanced `DEBIT`/`CREDIT` rows in `ledger_entries`, and writes a `PAYMENT_COMPLETED` row to `outbox_events`.
2. **Locked Full Refund (`POST /api/v1/payments/{id}/refund`)** — Locks the `payment_transactions` row first (`findByIdForUpdate` with `@Lock(LockModeType.PESSIMISTIC_WRITE)` / `SELECT ... FOR UPDATE`), rejects any status other than `COMPLETED` with `409 Conflict` (`IllegalStateException` mapped to RFC 7807 `ProblemDetail`), locks both accounts in sorted UUID order, verifies the receiver still has sufficient balance, reverses balances, appends 2 compensating `DEBIT`/`CREDIT` rows (preserving original rows), sets status to `REFUNDED`, and emits a `PAYMENT_REFUNDED` outbox event.
3. **Ordered Events & Webhook Safety** — `PAYMENT_REFUNDED` reuses the parent `tx.id` as `aggregate_id` (Kafka partition key) so downstream consumers preserve ordering behind `PAYMENT_COMPLETED`, while generating a new `outbox_events.id` so webhook `X-Event-Id` deduplication does not treat the refund webhook as a duplicate delivery.
4. **Database-Level Immutability** — PL/pgSQL trigger `trg_ledger_entries_immutable` (`prevent_ledger_entry_modification()`) blocks `UPDATE` and `DELETE` on `ledger_entries` from any caller, including manual SQL or application bugs.

---

## API Reference

Base URL (local): `http://127.0.0.1:8081`

| Method & Path | Required Header | Request Body | Responses |
| :--- | :--- | :--- | :--- |
| **`POST /api/v1/payments`** | `Idempotency-Key` | `{ "sourceAccountId": "uuid", "destinationAccountId": "uuid", "amount": 25.00, "currency": "INR", "webhookUrl": "optional" }` | `201 Created` / `200 OK` with payment ID and transaction details |
| **`POST /api/v1/payments/{id}/refund`** | — | None | `200 OK` on full refund · `409 Conflict` (`ProblemDetail`) if already `REFUNDED` or not `COMPLETED` · `404 Not Found` (`ProblemDetail`) if transaction does not exist |

---

## Database Scripts & Reconciliation

* **`src/main/resources/sql/immutability_and_reconciliation.sql`** — Defines `prevent_ledger_entry_modification()` and attaches the row-level `BEFORE UPDATE OR DELETE` trigger `trg_ledger_entries_immutable` to `ledger_entries`.
* **`src/main/resources/sql/reconciliation_checks.sql`** — Runs two integrity queries:
  1. **Per-account drift:** Compares cached `accounts.balance` (`stored_balance`) against the computed sum from `ledger_entries` (`ledger_balance`).
  2. **Global double-entry balance:** Compares `total_credits` vs. `total_debits` (`net_difference`, expected `0.0000`).

---

## Local Setup & Running Tests (PowerShell)

### Prerequisites
* Docker Desktop (running PostgreSQL container `payment-postgres` with database `payment_ledger_db` and user `payment_user`, plus Redis and Kafka)
* JDK matching the Maven project configuration
* k6 CLI (for HTTP concurrency scripts)

### 1. Start Infrastructure & Application

```powershell
# Confirm containers are running
docker ps --format "table {{.Names}}\t{{.Status}}"

# Apply immutability trigger (if not yet applied on a fresh DB)
Get-Content src\main\resources\sql\immutability_and_reconciliation.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db

# Start Spring Boot locally on port 8081
.\mvnw spring-boot:run
```

> Make sure `schema.sql` reflects `'REFUNDED'` in `payment_transactions_status_check` when initializing a fresh database.

### 2. Run k6 HTTP Concurrency Tests

Keep `vus` at `10` to saturate the typical default HikariCP pool size (`10`) while avoiding Windows ephemeral port exhaustion.

```powershell
k6 run k6\concurrent_refund_test.js
k6 run k6\abba_deadlock_test.js
```

### 3. Run Reconciliation Checks

```powershell
Get-Content src\main\resources\sql\reconciliation_checks.sql -Raw | `
  docker exec -i payment-postgres psql -v ON_ERROR_STOP=1 -U payment_user -d payment_ledger_db
```

### 4. Run JUnit 5 Integration Tests

Stop the standalone `spring-boot:run` process first if you want clean outbox logs and a single Hikari pool against PostgreSQL (Docker containers stay up).

```powershell
# Run concurrency integration suite (uses live Docker Postgres / Redis / Kafka)
.\mvnw test -Dtest=PaymentConcurrencyIntegrationTest

# Skip Docker-dependent integration tests during fast offline runs
.\mvnw test "-DexcludedGroups=integration"
```

---

## Verified Test Results

### Day 8 — Refund & Reconciliation Proof (`txId: be467ed9-73d3-44d8-84b6-2c8c61fbc486`)

| Check | Result |
| :--- | :--- |
| **`ledger_entries`** | `4` rows preserved: original `DEBIT`/`CREDIT` pair of `50.0000` (`11:09:02` UTC) + compensating reversal pair of `50.0000` (`11:43:47` UTC) |
| **`outbox_events`** | `2` `PUBLISHED` rows (`PAYMENT_COMPLETED`, `PAYMENT_REFUNDED`), same `aggregate_id`, distinct `id`s |
| **Global reconciliation** | `total_credits = 1150.0000`, `total_debits = 1150.0000`, `net_difference = 0.0000` |
| **Per-account drift** | Acme: `0.0000` · Rahul: `10000.0000` *(initial seeded balance inserted without an opening treasury ledger row)* |

### Day 9 — Concurrency & Deadlock Verification

| Suite | Scenario | Actual Result |
| :--- | :--- | :--- |
| **`k6/concurrent_refund_test.js`** | `10` VUs × `1` iter racing to refund `txId: 53aa1e66-78ad-436b-aab5-6a2e9781cfac` (`25.00 INR`) | `refund_200_ok = 1`, `refund_409_conflict = 9`, `refund_unexpected = 0` (`10/10` checks passed; race burst `0.1s`, total `1.8s`; `iteration_duration` avg `105.64ms`, min `81.77ms`, max `129.87ms`) |
| **`k6/abba_deadlock_test.js`** | `10` VUs × `2` iters (`10` A-to-B + `10` B-to-A, `10.00 INR` each, unique `Idempotency-Key` per call) | `transfer_ok = 20`, `transfer_unexpected = 0` (`20/20` checks passed, `0.00%` failed; `0.8s`, `25.81 req/s`; `http_req_duration` avg `303.47ms`, min `70.15ms`, med `294.61ms`, p90 `481.7ms`, p95 `518.38ms`, max `547.17ms`) |
| **`PaymentConcurrencyIntegrationTest`** | JUnit 5 `@SpringBootTest` + `CountDownLatch`: 10-thread refund race (`50.00 INR`) + 10-thread × 3-round AB-BA transfers (`30` transfers, `10.00 INR` each) | `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0` (`BUILD SUCCESS` in `21.206 s`). Verified status `REFUNDED`, restored balances (`500.0000`/`0.0000` and `1000.0000`/`1000.0000`), `4` refund ledger rows, `1` `PAYMENT_REFUNDED` event, `60` AB-BA ledger rows, and global net `0` |

> **Note on k6 output:** `concurrent_refund_test.js` reports `http_req_failed: 81.81% (9 out of 11)` because k6 counts HTTP `409 Conflict` as a failed response by default. Those 9 `409` responses are the expected pessimistic-lock rejection behavior, enforced via custom `Counter` thresholds (`refund_200_ok == 1`, `refund_409_conflict == 9`, `refund_unexpected == 0`).

---

## Real Issues Caught & Resolved

* **Hibernate 7 `StaleObjectStateException` on new inserts:** Manually calling `.id(UUID.randomUUID())` caused Spring Data JPA to treat brand-new `LedgerEntry`/`OutboxEvent` rows as detached entities and invoke `merge()` instead of `persist()`. Removing manual UUID assignment let `@GeneratedValue(strategy = GenerationType.UUID)` persist normally.
* **`created_at` `NOT NULL` violation (`SQLState 23502`):** Hibernate explicitly sent `null` in `INSERT`, overriding PostgreSQL's `DEFAULT CURRENT_TIMESTAMP`. Fixed by populating `.createdAt(now)` before saving.
* **Status `CHECK` constraint (`SQLState 23514`):** `payment_transactions_status_check` rejected `'REFUNDED'` until updated via `ALTER TABLE`.
* **Controller route mapping (`404`):** `@PostMapping("/{id}/refund")` under class-level `@RequestMapping("/api/v1")` registered `/api/v1/{id}/refund`; updated to `@PostMapping("/payments/{id}/refund")`.
* **Windows ephemeral port exhaustion (`BindException`):** Diagnosed `18,017` `TIME_WAIT` sockets (PID `0`) exhausting a `16,384` dynamic port range (`49152`–`65535`) against Docker Postgres.
* **Integration test query & constraint mismatches:** Fixed `aggregate_id` parameter binding (`txId` as `UUID` instead of `txId.toString()`), matched `PaymentResponse` ID accessor, and aligned seeded `account_type` values with `accounts_account_type_check`.

---

## Known Gaps & Future Enhancements

Intentionally left out of the initial scope to keep the core engine focused:

* **Redis-miss idempotency fallback:** Wire `findByIdempotencyKey` into `PaymentService.processPayment` to fall back to PostgreSQL when Redis keys miss or expire.
* **Harder ledger permissions:** Add a statement-level `BEFORE TRUNCATE` trigger on `ledger_entries` (row-level triggers do not fire on `TRUNCATE`) and revoke `UPDATE`, `DELETE`, and `TRUNCATE` privileges from the application database user.
* **Treasury opening entries:** Fund seeded and integration-test accounts from a `SYSTEM` treasury account so per-account drift reads `0.0000` across all accounts.
* **Webhook verification for refunds:** Test `PAYMENT_REFUNDED` delivery with both a live `webhookUrl` and a failing URL to confirm DLT routing on refund events.
* **Partial refunds:** Introduce a dedicated `refunds` table (each with its own `idempotency_key` and `amount`) validated against the parent payment total.
* **Read APIs & Docs:** `GET /api/v1/payments/{id}`, `GET /api/v1/payments/{id}/ledger`, and OpenAPI/Swagger documentation.
* **Observability, Migrations & CI:** Spring Boot Actuator + Micrometer metrics, MDC correlation IDs across HTTP/Outbox/Kafka/Webhook logs, DLT replay endpoint, Flyway migrations, containerized Spring Boot service (`Dockerfile` + full `docker-compose.yml`), Testcontainers, and GitHub Actions CI.
* **Production hardening:** Authentication/authorization (JWT or API keys), rate limiting, multi-currency FX ledger, and optional Debezium CDC instead of `FOR UPDATE SKIP LOCKED` polling.

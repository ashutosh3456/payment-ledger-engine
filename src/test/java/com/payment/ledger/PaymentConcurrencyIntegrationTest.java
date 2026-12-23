package com.payment.ledger;

import com.payment.ledger.dto.PaymentRequest;
import com.payment.ledger.dto.PaymentResponse;
import com.payment.ledger.service.PaymentService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@Tag("integration")
class PaymentConcurrencyIntegrationTest {

    @Autowired
    private PaymentService paymentService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private void seedAccount(UUID id, String ownerName, String accountType, BigDecimal balance) {
        Timestamp now = Timestamp.from(Instant.now());
        jdbcTemplate.update("""
                INSERT INTO accounts (id, owner_name, account_type, balance, currency, version, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'INR', 0, ?, ?)
                """, id, ownerName, accountType, balance, now, now);
    }

    @Test
    void shouldAllowOnlyOneRefundWhenTenThreadsRace() throws InterruptedException {
        UUID sourceId = UUID.randomUUID();
        UUID destId = UUID.randomUUID();
        seedAccount(sourceId, "IT Refund Sender", "USER_WALLET", new BigDecimal("500.0000"));
        seedAccount(destId, "IT Refund Receiver", "MERCHANT", new BigDecimal("0.0000"));

        PaymentRequest req = new PaymentRequest(sourceId, destId, new BigDecimal("50.00"), "INR", null);
        PaymentResponse created = paymentService.processPayment("it-refund-" + UUID.randomUUID(), req);
        UUID txId = created.transactionId();

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        AtomicInteger successes = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        List<Throwable> unexpected = new CopyOnWriteArrayList<>();

        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        paymentService.refundPayment(txId);
                        successes.incrementAndGet();
                    } catch (IllegalStateException ex) {
                        conflicts.incrementAndGet();
                    } catch (Throwable ex) {
                        unexpected.add(ex);
                    } finally {
                        done.countDown();
                    }
                });
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS), "Worker threads did not get ready in time");
            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS), "Refund race threads did not finish in time");
        } finally {
            pool.shutdown();
        }

        assertTrue(unexpected.isEmpty(), () -> "Unexpected errors: " + unexpected);
        assertEquals(1, successes.get(), "Exactly one refund must succeed");
        assertEquals(9, conflicts.get(), "All other 9 refunds must fail with IllegalStateException");

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM payment_transactions WHERE id = ?", String.class, txId);
        assertEquals("REFUNDED", status);

        BigDecimal sourceBalance = jdbcTemplate.queryForObject(
                "SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, sourceId);
        BigDecimal destBalance = jdbcTemplate.queryForObject(
                "SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, destId);
        assertEquals(0, sourceBalance.compareTo(new BigDecimal("500.0000")));
        assertEquals(0, destBalance.compareTo(new BigDecimal("0.0000")));

        Integer ledgerRows = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM ledger_entries WHERE transaction_id = ?", Integer.class, txId);
        assertEquals(4, ledgerRows, "Expected 2 original + 2 compensating ledger rows");

        Integer refundEvents = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PAYMENT_REFUNDED'",
                Integer.class, txId);
        assertEquals(1, refundEvents, "Expected exactly 1 PAYMENT_REFUNDED outbox event");
    }

    @Test
    void shouldNotDeadlockUnderOpposingABBATransfers() throws InterruptedException {
        UUID accountA = UUID.randomUUID();
        UUID accountB = UUID.randomUUID();
        seedAccount(accountA, "IT ABBA A", "USER_WALLET", new BigDecimal("1000.0000"));
        seedAccount(accountB, "IT ABBA B", "USER_WALLET", new BigDecimal("1000.0000"));

        int threads = 10;
        int roundsPerThread = 3;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        AtomicInteger successes = new AtomicInteger();
        List<Throwable> unexpected = new CopyOnWriteArrayList<>();
        String runId = UUID.randomUUID().toString();

        try {
            for (int t = 0; t < threads; t++) {
                final int threadIdx = t;
                final boolean isForward = (t % 2 == 0);
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        for (int r = 0; r < roundsPerThread; r++) {
                            UUID src = isForward ? accountA : accountB;
                            UUID dst = isForward ? accountB : accountA;
                            PaymentRequest req = new PaymentRequest(src, dst, new BigDecimal("10.00"), "INR", null);
                            paymentService.processPayment(
                                    "it-abba-" + runId + "-t" + threadIdx + "-r" + r, req);
                            successes.incrementAndGet();
                        }
                    } catch (Throwable ex) {
                        unexpected.add(ex);
                    } finally {
                        done.countDown();
                    }
                });
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS), "Opposing transfers timed out (possible deadlock)");
        } finally {
            pool.shutdown();
        }

        assertTrue(unexpected.isEmpty(), () -> "Unexpected errors (check for 40P01 deadlock): " + unexpected);
        assertEquals(threads * roundsPerThread, successes.get());

        BigDecimal balanceA = jdbcTemplate.queryForObject(
                "SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, accountA);
        BigDecimal balanceB = jdbcTemplate.queryForObject(
                "SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, accountB);
        assertEquals(0, balanceA.compareTo(new BigDecimal("1000.0000")));
        assertEquals(0, balanceB.compareTo(new BigDecimal("1000.0000")));

        Integer ledgerRows = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM ledger_entries WHERE account_id IN (?, ?)",
                Integer.class, accountA, accountB);
        assertEquals(threads * roundsPerThread * 2, ledgerRows);

        BigDecimal globalNet = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE -amount END), 0)
                FROM ledger_entries
                """, BigDecimal.class);
        assertEquals(0, globalNet.compareTo(BigDecimal.ZERO));
    }
}
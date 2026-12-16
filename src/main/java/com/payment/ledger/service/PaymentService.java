package com.payment.ledger.service;

import com.payment.ledger.dto.PaymentRequest;
import com.payment.ledger.dto.PaymentResponse;
import com.payment.ledger.entity.Account;
import com.payment.ledger.entity.LedgerEntry;
import com.payment.ledger.entity.OutboxEvent;
import com.payment.ledger.entity.PaymentTransaction;
import com.payment.ledger.exception.DuplicateRequestException;
import com.payment.ledger.exception.PaymentProcessingException;
import com.payment.ledger.repository.AccountRepository;
import com.payment.ledger.repository.LedgerEntryRepository;
import com.payment.ledger.repository.OutboxEventRepository;
import com.payment.ledger.repository.PaymentTransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final IdempotencyService idempotencyService;
    private final AccountRepository accountRepository;
    private final PaymentTransactionRepository paymentTransactionRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    public PaymentResponse processPayment(String idempotencyKey, PaymentRequest request) {
        String payloadHash = idempotencyService.computePayloadHash(request);

        // 1. Redis gatekeeper (OUTSIDE DB transaction)
        Optional<PaymentResponse> cachedResponse = idempotencyService.acquireOrGetCached(idempotencyKey, payloadHash);
        if (cachedResponse.isPresent()) {
            return cachedResponse.get();
        }

        try {
            // 2. Programmatic ACID DB transaction (locks, balances, ledger, outbox)
            PaymentResponse response = transactionTemplate.execute(status ->
                    executeAtomicTransfer(idempotencyKey, request)
            );

            // 3. Cache completed receipt + payloadHash in Redis (OUTSIDE DB transaction)
            idempotencyService.saveCompletedResponse(idempotencyKey, payloadHash, response);
            return response;

        } catch (DuplicateRequestException ex) {
            // Another thread owns this key; do NOT delete their lock
            throw ex;
        } catch (Exception ex) {
            // Release Redis IN_PROGRESS lock so failed requests can be safely retried
            idempotencyService.releaseLock(idempotencyKey);
            throw ex;
        }
    }

    private PaymentResponse executeAtomicTransfer(String idempotencyKey, PaymentRequest request) {
        UUID sourceId = request.sourceAccountId();
        UUID destId = request.destinationAccountId();

        if (sourceId.equals(destId)) {
            throw new PaymentProcessingException("Source and destination accounts cannot be the same.");
        }

        // 1. Lock accounts in ascending UUID order to prevent circular deadlocks
        UUID firstLockId = sourceId.compareTo(destId) < 0 ? sourceId : destId;
        UUID secondLockId = sourceId.compareTo(destId) < 0 ? destId : sourceId;

        Account firstLocked = accountRepository.findByIdForUpdate(firstLockId)
                .orElseThrow(() -> new PaymentProcessingException("Account not found: " + firstLockId));
        Account secondLocked = accountRepository.findByIdForUpdate(secondLockId)
                .orElseThrow(() -> new PaymentProcessingException("Account not found: " + secondLockId));

        Account sourceAccount = firstLocked.getId().equals(sourceId) ? firstLocked : secondLocked;
        Account destinationAccount = firstLocked.getId().equals(destId) ? firstLocked : secondLocked;

        // 2. Validate currency and sufficient balance
        String normalizedCurrency = request.currency().toUpperCase();
        if (!sourceAccount.getCurrency().equalsIgnoreCase(normalizedCurrency)
                || !destinationAccount.getCurrency().equalsIgnoreCase(normalizedCurrency)) {
            throw new PaymentProcessingException("Currency mismatch between accounts and payment request.");
        }

        BigDecimal amount = request.amount();
        if (sourceAccount.getBalance().compareTo(amount) < 0) {
            throw new PaymentProcessingException(
                    "Insufficient funds in source account. Available: " + sourceAccount.getBalance()
            );
        }

        // 3. Update fast read-projection balances
        OffsetDateTime now = OffsetDateTime.now();
        sourceAccount.setBalance(sourceAccount.getBalance().subtract(amount));
        sourceAccount.setUpdatedAt(now);

        destinationAccount.setBalance(destinationAccount.getBalance().add(amount));
        destinationAccount.setUpdatedAt(now);

        accountRepository.saveAll(List.of(sourceAccount, destinationAccount));

        // 4. Record PaymentTransaction (UNIQUE constraint on idempotencyKey acts as DB-level safety net)
        PaymentTransaction transaction = PaymentTransaction.builder()
                .idempotencyKey(idempotencyKey)
                .sourceAccountId(sourceId)
                .destinationAccountId(destId)
                .amount(amount)
                .currency(normalizedCurrency)
                .status(PaymentTransaction.TransactionStatus.COMPLETED)
                .webhookUrl(request.webhookUrl())
                .createdAt(now)
                .updatedAt(now)
                .build();
        transaction = paymentTransactionRepository.save(transaction);

        // 5. Append two immutable Double-Entry Ledger rows (DEBIT + CREDIT)
        LedgerEntry debitEntry = LedgerEntry.builder()
                .transactionId(transaction.getId())
                .accountId(sourceId)
                .entryType(LedgerEntry.EntryType.DEBIT)
                .amount(amount)
                .createdAt(now)
                .build();

        LedgerEntry creditEntry = LedgerEntry.builder()
                .transactionId(transaction.getId())
                .accountId(destId)
                .entryType(LedgerEntry.EntryType.CREDIT)
                .amount(amount)
                .createdAt(now)
                .build();

        ledgerEntryRepository.saveAll(List.of(debitEntry, creditEntry));

        // 6. Write Transactional Outbox event in the exact same ACID transaction
        PaymentResponse response = new PaymentResponse(
                transaction.getId(),
                transaction.getIdempotencyKey(),
                transaction.getSourceAccountId(),
                transaction.getDestinationAccountId(),
                transaction.getAmount(),
                transaction.getCurrency(),
                transaction.getStatus().name(),
                transaction.getCreatedAt()
        );

        OutboxEvent outboxEvent = OutboxEvent.builder()
                .aggregateType("PAYMENT")
                .aggregateId(transaction.getId())
                .eventType("PAYMENT_COMPLETED")
                .payload(serializeOutboxPayload(response, request.webhookUrl()))
                .status(OutboxEvent.OutboxStatus.PENDING)
                .retryCount(0)
                .createdAt(now)
                .build();
        outboxEventRepository.save(outboxEvent);

        log.info("Completed payment txId={}, key={}, amount={} {} from {} to {}",
                transaction.getId(), idempotencyKey, amount, normalizedCurrency, sourceId, destId);

        return response;
    }

    private String serializeOutboxPayload(PaymentResponse response, String webhookUrl) {
        try {
            return objectMapper.writeValueAsString(Map.of(
                    "transactionId", response.transactionId(),
                    "idempotencyKey", response.idempotencyKey(),
                    "sourceAccountId", response.sourceAccountId(),
                    "destinationAccountId", response.destinationAccountId(),
                    "amount", response.amount(),
                    "currency", response.currency(),
                    "status", response.status(),
                    "webhookUrl", webhookUrl != null ? webhookUrl : "",
                    "createdAt", response.createdAt()
            ));
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed to serialize outbox payload for txId=" + response.transactionId(), e);
        }
    }
}
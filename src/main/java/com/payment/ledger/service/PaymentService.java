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
import org.springframework.transaction.annotation.Transactional;
import java.util.LinkedHashMap;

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

    @Transactional
    public PaymentResponse refundPayment(UUID transactionId) {
        // 1. Lock the transaction FIRST so concurrent refunds serialize here
        PaymentTransaction tx = paymentTransactionRepository.findByIdForUpdate(transactionId)
                .orElseThrow(() -> new IllegalArgumentException("Payment transaction not found: " + transactionId));

        // 2. Only COMPLETED payments can be refunded (blocks double-refunds)
        if (tx.getStatus() != PaymentTransaction.TransactionStatus.COMPLETED) {
            throw new IllegalStateException(
                    "Payment " + transactionId + " cannot be refunded in status: " + tx.getStatus()
            );
        }

        OffsetDateTime now = OffsetDateTime.now();

        // 3. Lock BOTH accounts in consistent UUID order to prevent AB-BA deadlocks
        UUID sourceId = tx.getSourceAccountId();
        UUID destId = tx.getDestinationAccountId();

        UUID firstId = sourceId.compareTo(destId) < 0 ? sourceId : destId;
        UUID secondId = sourceId.compareTo(destId) < 0 ? destId : sourceId;

        Account firstAccount = accountRepository.findByIdForUpdate(firstId)
                .orElseThrow(() -> new IllegalArgumentException("Account not found: " + firstId));
        Account secondAccount = accountRepository.findByIdForUpdate(secondId)
                .orElseThrow(() -> new IllegalArgumentException("Account not found: " + secondId));

        Account sourceAccount = sourceId.equals(firstId) ? firstAccount : secondAccount;
        Account destAccount = destId.equals(firstId) ? firstAccount : secondAccount;

        // 4. Receiver must still have enough funds to reverse the transfer
        BigDecimal amount = tx.getAmount();
        if (destAccount.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException(
                    "Insufficient balance in destination account to refund transaction: " + transactionId
            );
        }

        // 5. Reverse balances (receiver -> sender)
        destAccount.setBalance(destAccount.getBalance().subtract(amount));
        sourceAccount.setBalance(sourceAccount.getBalance().add(amount));

        // 6. Append 2 compensating immutable ledger entries
        LedgerEntry destDebit = LedgerEntry.builder()
                .transactionId(tx.getId())
                .accountId(destId)
                .entryType(LedgerEntry.EntryType.DEBIT)
                .amount(amount)
                .createdAt(now)
                .build();

        LedgerEntry sourceCredit = LedgerEntry.builder()
                .transactionId(tx.getId())
                .accountId(sourceId)
                .entryType(LedgerEntry.EntryType.CREDIT)
                .amount(amount)
                .createdAt(now)
                .build();

        ledgerEntryRepository.saveAll(List.of(destDebit, sourceCredit));

        // 7. Flip original transaction status to REFUNDED
        tx.setStatus(PaymentTransaction.TransactionStatus.REFUNDED);
        tx.setUpdatedAt(now);

        // 8. Save PAYMENT_REFUNDED outbox event in the SAME DB transaction
        Map<String, Object> eventPayload = new LinkedHashMap<>();
        eventPayload.put("transactionId", tx.getId().toString());
        eventPayload.put("idempotencyKey", tx.getIdempotencyKey());
        eventPayload.put("sourceAccountId", sourceId.toString());
        eventPayload.put("destinationAccountId", destId.toString());
        eventPayload.put("amount", amount);
        eventPayload.put("currency", tx.getCurrency());
        eventPayload.put("status", PaymentTransaction.TransactionStatus.REFUNDED);
        eventPayload.put("webhookUrl", tx.getWebhookUrl());
        eventPayload.put("createdAt", OffsetDateTime.now().toString());

        OutboxEvent outboxEvent = OutboxEvent.builder()
                .aggregateType("PAYMENT")   // match existing value in PaymentService
                .aggregateId(tx.getId())     // same Kafka key -> same partition!
                .eventType("PAYMENT_REFUNDED")
                .payload(objectMapper.writeValueAsString(eventPayload))
                .status(OutboxEvent.OutboxStatus.PENDING)           // or "PENDING" if String
                .retryCount(0)
                .createdAt(now)
                .build();

        outboxEventRepository.save(outboxEvent);

        log.info("Refunded payment txId={}, amount={} {} from {} back to {}",
                tx.getId(), amount, tx.getCurrency(), destId, sourceId);

        PaymentResponse paymentResponse = new PaymentResponse(
                tx.getId(),
                tx.getIdempotencyKey(),
                tx.getSourceAccountId(),
                tx.getDestinationAccountId(),
                tx.getAmount(),
                tx.getCurrency(),
                tx.getStatus().name(),
                tx.getCreatedAt()
        );

        return paymentResponse;
    }
}
package com.payment.ledger.dto;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

public record LedgerEntryResponse(
        UUID id,
        UUID transactionId,
        UUID accountId,
        String entryType,
        BigDecimal amount,
        OffsetDateTime createdAt
) {}
package com.payment.ledger.service;

import com.payment.ledger.dto.CursorPageResponse;
import com.payment.ledger.dto.LedgerEntryResponse;
import com.payment.ledger.exception.AccountNotFoundException;
import com.payment.ledger.repository.AccountRepository;
import com.payment.ledger.repository.LedgerEntryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class LedgerQueryService {

    private static final int DEFAULT_LIMIT = 20;
    private static final int MAX_LIMIT = 100;

    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;

    private record DecodedCursor(OffsetDateTime createdAt, UUID id) {}

    @Transactional(readOnly = true)
    public CursorPageResponse<LedgerEntryResponse> getAccountLedger(UUID accountId, String cursor, Integer requestedLimit) {
        if (!accountRepository.existsById(accountId)) {
            throw new AccountNotFoundException(accountId);
        }

        int limit = normalizeLimit(requestedLimit);
        int fetchLimit = limit + 1;

        List<Object[]> rawRows;
        if (cursor == null || cursor.isBlank()) {
            rawRows = ledgerEntryRepository.findFirstPageByAccountId(accountId, fetchLimit);
        } else {
            DecodedCursor decoded = decodeCursor(cursor);
            rawRows = ledgerEntryRepository.findNextPageByAccountId(
                    accountId,
                    decoded.createdAt(),
                    decoded.id(),
                    fetchLimit
            );
        }

        boolean hasMore = rawRows.size() > limit;
        List<Object[]> pageRows = hasMore ? rawRows.subList(0, limit) : rawRows;

        List<LedgerEntryResponse> items = pageRows.stream()
                .map(this::mapRow)
                .toList();

        String nextCursor = null;
        if (hasMore && !items.isEmpty()) {
            LedgerEntryResponse lastItem = items.getLast();
            nextCursor = encodeCursor(lastItem.createdAt(), lastItem.id());
        }

        return new CursorPageResponse<>(items, nextCursor, hasMore, limit);
    }

    private int normalizeLimit(Integer requestedLimit) {
        if (requestedLimit == null) {
            return DEFAULT_LIMIT;
        }
        return Math.max(1, Math.min(requestedLimit, MAX_LIMIT));
    }

    private LedgerEntryResponse mapRow(Object[] row) {
        return new LedgerEntryResponse(
                toUuid(row[0]),
                toUuid(row[1]),
                toUuid(row[2]),
                row[3].toString(),
                (BigDecimal) row[4],
                toOffsetDateTime(row[5])
        );
    }

    private String encodeCursor(OffsetDateTime createdAt, UUID id) {
        String raw = createdAt.toInstant().toString() + "|" + id;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private DecodedCursor decodeCursor(String cursor) {
        try {
            byte[] decodedBytes = Base64.getUrlDecoder().decode(cursor);
            String raw = new String(decodedBytes, StandardCharsets.UTF_8);
            String[] parts = raw.split("\\|", 2);
            if (parts.length != 2) {
                throw new IllegalArgumentException("Malformed pagination cursor");
            }
            OffsetDateTime createdAt = Instant.parse(parts[0]).atOffset(ZoneOffset.UTC);
            UUID id = UUID.fromString(parts[1]);
            return new DecodedCursor(createdAt, id);
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid cursor parameter: " + cursor, e);
        }
    }

    private UUID toUuid(Object value) {
        return (value instanceof UUID u) ? u : UUID.fromString(value.toString());
    }

    private OffsetDateTime toOffsetDateTime(Object value) {
        if (value instanceof OffsetDateTime odt) {
            return odt;
        }
        if (value instanceof Instant instant) {
            return instant.atOffset(ZoneOffset.UTC);
        }
        if (value instanceof Timestamp ts) {
            return ts.toInstant().atOffset(ZoneOffset.UTC);
        }
        return OffsetDateTime.parse(value.toString());
    }
}
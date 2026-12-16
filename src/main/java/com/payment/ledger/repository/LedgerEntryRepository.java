package com.payment.ledger.repository;

import com.payment.ledger.entity.LedgerEntry;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, UUID> {

    @Query(value = """
            SELECT id, transaction_id, account_id, entry_type, amount, created_at
            FROM ledger_entries
            WHERE account_id = :accountId
            ORDER BY created_at DESC, id DESC
            LIMIT :fetchLimit
            """, nativeQuery = true)
    List<Object[]> findFirstPageByAccountId(
            @Param("accountId") UUID accountId,
            @Param("fetchLimit") int fetchLimit
    );

    @Query(value = """
            SELECT id, transaction_id, account_id, entry_type, amount, created_at
            FROM ledger_entries
            WHERE account_id = :accountId
              AND (created_at, id) < (:cursorCreatedAt, :cursorId)
            ORDER BY created_at DESC, id DESC
            LIMIT :fetchLimit
            """, nativeQuery = true)
    List<Object[]> findNextPageByAccountId(
            @Param("accountId") UUID accountId,
            @Param("cursorCreatedAt") OffsetDateTime cursorCreatedAt,
            @Param("cursorId") UUID cursorId,
            @Param("fetchLimit") int fetchLimit
    );
}
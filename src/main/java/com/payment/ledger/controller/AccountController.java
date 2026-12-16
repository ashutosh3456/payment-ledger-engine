package com.payment.ledger.controller;

import com.payment.ledger.dto.CursorPageResponse;
import com.payment.ledger.dto.LedgerEntryResponse;
import com.payment.ledger.service.LedgerQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/accounts")
@RequiredArgsConstructor
public class AccountController {

    private final LedgerQueryService ledgerQueryService;
    // Keep your existing AccountRepository / AccountService field here

    // Keep your existing @GetMapping("/{accountId}") method here

    @GetMapping("/{accountId}/ledger")
    public ResponseEntity<CursorPageResponse<LedgerEntryResponse>> getAccountLedger(
            @PathVariable UUID accountId,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false, defaultValue = "20") Integer limit
    ) {
        return ResponseEntity.ok(ledgerQueryService.getAccountLedger(accountId, cursor, limit));
    }
}
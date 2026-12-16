package com.payment.ledger.exception;

public class IdempotencyConflictException extends RuntimeException {
    public IdempotencyConflictException(String idempotencyKey) {
        super("A payment with Idempotency-Key '" + idempotencyKey + "' is currently in progress.");
    }
}
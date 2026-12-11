package com.payment.ledger.service;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.payment.ledger.dto.PaymentResponse;
import com.payment.ledger.exception.DuplicateRequestException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    private static final String KEY_PREFIX = "idempotency:";
    private static final String IN_PROGRESS = "IN_PROGRESS";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Atomically acquires an idempotency lock via Redis SET NX EX.
     * - Returns Optional.of(PaymentResponse) if this key already completed earlier.
     * - Throws DuplicateRequestException if another thread is actively processing it.
     * - Returns Optional.empty() if lock was newly acquired and caller should proceed.
     */
    public Optional<PaymentResponse> acquireOrGetCached(String idempotencyKey) {
        String redisKey = KEY_PREFIX + idempotencyKey;

        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(redisKey, IN_PROGRESS, TTL);

        if (Boolean.TRUE.equals(acquired)) {
            return Optional.empty();
        }

        String existingValue = redisTemplate.opsForValue().get(redisKey);

        if (existingValue == null) {
            // Key expired right between setIfAbsent and get; retry once
            return acquireOrGetCached(idempotencyKey);
        }

        if (IN_PROGRESS.equals(existingValue)) {
            throw new DuplicateRequestException(
                    "Payment with idempotency key '" + idempotencyKey + "' is currently being processed."
            );
        }

        try {
            PaymentResponse cachedResponse = objectMapper.readValue(existingValue, PaymentResponse.class);
            log.info("Idempotency cache hit for key={}", idempotencyKey);
            return Optional.of(cachedResponse);
        } catch (JacksonException e) {
            throw new IllegalStateException("Corrupted idempotency payload in Redis for key=" + idempotencyKey, e);
        }
    }

    public void saveCompletedResponse(String idempotencyKey, PaymentResponse response) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        try {
            String json = objectMapper.writeValueAsString(response);
            redisTemplate.opsForValue().set(redisKey, json, TTL);
        } catch (JacksonException e) {
            log.error("Failed to serialize PaymentResponse for Redis key={}", idempotencyKey, e);
        }
    }

    public void releaseOnFailure(String idempotencyKey) {
        redisTemplate.delete(KEY_PREFIX + idempotencyKey);
    }
}
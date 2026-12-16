package com.payment.ledger.service;

import com.payment.ledger.dto.PaymentRequest;
import com.payment.ledger.dto.PaymentResponse;
import com.payment.ledger.exception.IdempotencyConflictException;
import com.payment.ledger.exception.IdempotencyPayloadMismatchException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private static final String KEY_PREFIX = "idempotency:payment:";
    private static final String IN_PROGRESS_PREFIX = "IN_PROGRESS:";
    private static final Duration LOCK_TTL = Duration.ofMinutes(5);
    private static final Duration COMPLETED_TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    private record CachedIdempotencyRecord(String payloadHash, PaymentResponse response) {}

    public String computePayloadHash(PaymentRequest request) {
        String normalizedAmount = request.amount().stripTrailingZeros().toPlainString();
        String webhook = request.webhookUrl() != null ? request.webhookUrl().trim() : "";
        String canonical = String.join("|",
                request.sourceAccountId().toString(),
                request.destinationAccountId().toString(),
                normalizedAmount,
                request.currency().trim().toUpperCase(),
                webhook
        );

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hashBytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    public Optional<PaymentResponse> acquireOrGetCached(String idempotencyKey, String payloadHash) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        String inProgressValue = IN_PROGRESS_PREFIX + payloadHash;

        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(redisKey, inProgressValue, LOCK_TTL);
        if (Boolean.TRUE.equals(acquired)) {
            return Optional.empty();
        }

        String existingValue = redisTemplate.opsForValue().get(redisKey);
        if (existingValue == null) {
            // Key expired right between setIfAbsent and get; retry lock once
            Boolean reacquired = redisTemplate.opsForValue().setIfAbsent(redisKey, inProgressValue, LOCK_TTL);
            if (Boolean.TRUE.equals(reacquired)) {
                return Optional.empty();
            }
            throw new IdempotencyConflictException(idempotencyKey);
        }

        if (existingValue.startsWith(IN_PROGRESS_PREFIX)) {
            String inFlightHash = existingValue.substring(IN_PROGRESS_PREFIX.length());
            if (!inFlightHash.equals(payloadHash)) {
                throw new IdempotencyPayloadMismatchException(idempotencyKey);
            }
            throw new IdempotencyConflictException(idempotencyKey);
        }

        try {
            CachedIdempotencyRecord cached = objectMapper.readValue(existingValue, CachedIdempotencyRecord.class);
            if (!cached.payloadHash().equals(payloadHash)) {
                throw new IdempotencyPayloadMismatchException(idempotencyKey);
            }
            log.info("Idempotent replay hit for key={}", idempotencyKey);
            return Optional.of(cached.response());
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed to deserialize cached idempotency record for key=" + idempotencyKey, e);
        }
    }

    public void saveCompletedResponse(String idempotencyKey, String payloadHash, PaymentResponse response) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        try {
            String json = objectMapper.writeValueAsString(new CachedIdempotencyRecord(payloadHash, response));
            redisTemplate.opsForValue().set(redisKey, json, COMPLETED_TTL);
        } catch (JacksonException e) {
            log.error("Failed to cache completed payment response for key={}", idempotencyKey, e);
        }
    }

    public void releaseLock(String idempotencyKey) {
        redisTemplate.delete(KEY_PREFIX + idempotencyKey);
    }
}
package com.payment.ledger.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
@RequiredArgsConstructor
public class ConsumerDeduplicationService {

    private static final String KEY_PREFIX = "dedup:";
    private static final String STATUS_PROCESSING = "PROCESSING";
    private static final String STATUS_COMPLETED = "COMPLETED";
    private static final Duration PROCESSING_TTL = Duration.ofMinutes(5);
    private static final Duration COMPLETED_TTL = Duration.ofDays(7);

    private final StringRedisTemplate redisTemplate;

    public enum ClaimResult {
        CLAIMED,
        ALREADY_PROCESSED,
        IN_PROGRESS
    }

    public ClaimResult tryClaim(String consumerGroup, String eventId) {
        String key = buildKey(consumerGroup, eventId);

        Boolean claimed = redisTemplate.opsForValue().setIfAbsent(key, STATUS_PROCESSING, PROCESSING_TTL);
        if (Boolean.TRUE.equals(claimed)) {
            return ClaimResult.CLAIMED;
        }

        String currentState = redisTemplate.opsForValue().get(key);
        if (currentState == null) {
            // Key expired right between setIfAbsent and get; retry claim once
            Boolean reclaimed = redisTemplate.opsForValue().setIfAbsent(key, STATUS_PROCESSING, PROCESSING_TTL);
            return Boolean.TRUE.equals(reclaimed) ? ClaimResult.CLAIMED : ClaimResult.IN_PROGRESS;
        }

        return STATUS_COMPLETED.equals(currentState)
                ? ClaimResult.ALREADY_PROCESSED
                : ClaimResult.IN_PROGRESS;
    }

    public void markCompleted(String consumerGroup, String eventId) {
        redisTemplate.opsForValue().set(buildKey(consumerGroup, eventId), STATUS_COMPLETED, COMPLETED_TTL);
    }

    public void release(String consumerGroup, String eventId) {
        redisTemplate.delete(buildKey(consumerGroup, eventId));
    }

    private String buildKey(String consumerGroup, String eventId) {
        return KEY_PREFIX + consumerGroup + ":" + eventId;
    }
}
package com.payment.ledger.service;

import com.payment.ledger.service.ConsumerDeduplicationService.ClaimResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ConsumerDeduplicationServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @InjectMocks
    private ConsumerDeduplicationService deduplicationService;

    private static final String GROUP = "webhook-delivery-group";
    private static final String EVENT_ID = "evt-101";
    private static final String KEY = "dedup:webhook-delivery-group:evt-101";

    @Test
    void tryClaim_returnsClaimed_whenKeyIsAbsent() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(KEY, "PROCESSING", Duration.ofMinutes(5))).thenReturn(true);

        ClaimResult result = deduplicationService.tryClaim(GROUP, EVENT_ID);

        assertEquals(ClaimResult.CLAIMED, result);
    }

    @Test
    void tryClaim_returnsAlreadyProcessed_whenKeyIsCompleted() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(KEY, "PROCESSING", Duration.ofMinutes(5))).thenReturn(false);
        when(valueOperations.get(KEY)).thenReturn("COMPLETED");

        ClaimResult result = deduplicationService.tryClaim(GROUP, EVENT_ID);

        assertEquals(ClaimResult.ALREADY_PROCESSED, result);
    }

    @Test
    void tryClaim_returnsInProgress_whenKeyIsProcessing() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(KEY, "PROCESSING", Duration.ofMinutes(5))).thenReturn(false);
        when(valueOperations.get(KEY)).thenReturn("PROCESSING");

        ClaimResult result = deduplicationService.tryClaim(GROUP, EVENT_ID);

        assertEquals(ClaimResult.IN_PROGRESS, result);
    }

    @Test
    void tryClaim_reclaimsOnce_whenKeyExpiresBetweenSetAndGet() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(KEY, "PROCESSING", Duration.ofMinutes(5)))
                .thenReturn(false, true);
        when(valueOperations.get(KEY)).thenReturn(null);

        ClaimResult result = deduplicationService.tryClaim(GROUP, EVENT_ID);

        assertEquals(ClaimResult.CLAIMED, result);
    }

    @Test
    void markCompleted_setsCompletedWithSevenDayTtl() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);

        deduplicationService.markCompleted(GROUP, EVENT_ID);

        verify(valueOperations).set(KEY, "COMPLETED", Duration.ofDays(7));
    }

    @Test
    void release_deletesDedupKey() {
        deduplicationService.release(GROUP, EVENT_ID);

        verify(redisTemplate).delete(KEY);
    }
}
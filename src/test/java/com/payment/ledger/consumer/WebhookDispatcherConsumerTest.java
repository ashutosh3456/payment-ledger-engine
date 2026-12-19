package com.payment.ledger.consumer;

import com.payment.ledger.service.ConsumerDeduplicationService;
import com.payment.ledger.service.ConsumerDeduplicationService.ClaimResult;
import com.payment.ledger.service.WebhookSignatureService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WebhookDispatcherConsumerTest {

    @Mock
    private ConsumerDeduplicationService deduplicationService;

    @Mock
    private WebhookSignatureService signatureService;

    private WebhookDispatcherConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new WebhookDispatcherConsumer(
                deduplicationService,
                signatureService,
                new ObjectMapper()
        );
    }

    @Test
    void onPaymentEvent_throwsIllegalArgumentException_onInvalidJson() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 1L, "tx-1", "not-valid-json"
        );

        assertThrows(IllegalArgumentException.class, () -> consumer.onPaymentEvent(record));
        verifyNoInteractions(deduplicationService, signatureService);
    }

    @Test
    void onPaymentEvent_skipsDelivery_whenWebhookUrlMissing() {
        String payload = "{\"eventId\":\"evt-1\",\"eventType\":\"PAYMENT_COMPLETED\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 2L, "tx-1", payload
        );

        consumer.onPaymentEvent(record);

        verifyNoInteractions(deduplicationService, signatureService);
    }

    @Test
    void onPaymentEvent_prefersXEventIdHeader_andSkipsDuplicate() {
        String payload = "{\"eventId\":\"body-evt\",\"eventType\":\"PAYMENT_COMPLETED\",\"webhookUrl\":\"http://localhost:9999/webhook\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 3L, "tx-1", payload
        );
        record.headers().add("X-Event-Id", "header-evt".getBytes(StandardCharsets.UTF_8));

        when(deduplicationService.tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "header-evt"))
                .thenReturn(ClaimResult.ALREADY_PROCESSED);

        consumer.onPaymentEvent(record);

        verify(deduplicationService).tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "header-evt");
        verifyNoInteractions(signatureService);
    }

    @Test
    void onPaymentEvent_fallsBackToBodyEventId_whenHeaderMissing() {
        String payload = "{\"eventId\":\"body-evt\",\"eventType\":\"PAYMENT_COMPLETED\",\"webhookUrl\":\"http://localhost:9999/webhook\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 4L, "tx-1", payload
        );

        when(deduplicationService.tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "body-evt"))
                .thenReturn(ClaimResult.ALREADY_PROCESSED);

        consumer.onPaymentEvent(record);

        verify(deduplicationService).tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "body-evt");
    }

    @Test
    void onPaymentEvent_fallsBackToKeyAndEventType_whenNoEventIdExists() {
        String payload = "{\"eventType\":\"PAYMENT_COMPLETED\",\"webhookUrl\":\"http://localhost:9999/webhook\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 5L, "tx-99", payload
        );

        when(deduplicationService.tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "tx-99:PAYMENT_COMPLETED"))
                .thenReturn(ClaimResult.ALREADY_PROCESSED);

        consumer.onPaymentEvent(record);

        verify(deduplicationService).tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "tx-99:PAYMENT_COMPLETED");
    }

    @Test
    void onPaymentEvent_throwsIllegalStateException_whenEventIsInProgress() {
        String payload = "{\"eventType\":\"PAYMENT_COMPLETED\",\"webhookUrl\":\"http://localhost:9999/webhook\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "payment-events", 0, 6L, "tx-1", payload
        );
        record.headers().add("X-Event-Id", "evt-in-flight".getBytes(StandardCharsets.UTF_8));

        when(deduplicationService.tryClaim(WebhookDispatcherConsumer.CONSUMER_GROUP, "evt-in-flight"))
                .thenReturn(ClaimResult.IN_PROGRESS);

        assertThrows(IllegalStateException.class, () -> consumer.onPaymentEvent(record));
        verify(deduplicationService, never()).release(anyString(), anyString());
        verifyNoInteractions(signatureService);
    }
}
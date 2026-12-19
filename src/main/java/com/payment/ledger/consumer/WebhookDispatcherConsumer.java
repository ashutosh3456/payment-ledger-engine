package com.payment.ledger.consumer;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.payment.ledger.service.ConsumerDeduplicationService;
import com.payment.ledger.service.ConsumerDeduplicationService.ClaimResult;
import com.payment.ledger.service.WebhookSignatureService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class WebhookDispatcherConsumer {

    public static final String CONSUMER_GROUP = "webhook-delivery-group";
    private static final String EVENT_ID_HEADER = "X-Event-Id";

    private final ConsumerDeduplicationService deduplicationService;
    private final WebhookSignatureService signatureService;
    private final ObjectMapper objectMapper;
    private final RestClient restClient = buildRestClient();

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record WebhookEnvelope(String eventId, String eventType, String webhookUrl) {}

    @KafkaListener(
            topics = "${app.kafka.payment-events-topic:payment-events}",
            groupId = CONSUMER_GROUP
    )
    public void onPaymentEvent(ConsumerRecord<String, String> record) {
        String rawPayload = record.value();

        // Parse before claiming Redis lock so malformed poison pills go straight to retries / DLT
        WebhookEnvelope envelope;
        try {
            envelope = objectMapper.readValue(rawPayload, WebhookEnvelope.class);
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("Invalid JSON payload on partition=" + record.partition()
                    + " offset=" + record.offset(), ex);
        }

        if (envelope.webhookUrl() == null || envelope.webhookUrl().isBlank()) {
            log.debug("No webhookUrl present for key={}, skipping delivery", record.key());
            return;
        }

        String eventId = resolveEventId(record, envelope);
        ClaimResult claimResult = deduplicationService.tryClaim(CONSUMER_GROUP, eventId);

        if (claimResult == ClaimResult.ALREADY_PROCESSED) {
            log.info("Skipping duplicate webhook delivery for eventId={}", eventId);
            return;
        }
        if (claimResult == ClaimResult.IN_PROGRESS) {
            throw new IllegalStateException("Webhook delivery already in progress for eventId=" + eventId);
        }

        String timestamp = String.valueOf(Instant.now().getEpochSecond());
        String signature = signatureService.sign(timestamp, rawPayload);

        try {
            restClient.post()
                    .uri(envelope.webhookUrl().trim())
                    .contentType(MediaType.APPLICATION_JSON)
                    .header(EVENT_ID_HEADER, eventId)
                    .header("X-Webhook-Timestamp", timestamp)
                    .header("X-Webhook-Signature", signature)
                    .body(rawPayload)
                    .retrieve()
                    .toBodilessEntity();

            deduplicationService.markCompleted(CONSUMER_GROUP, eventId);
            log.info("Webhook delivered successfully: eventId={}, url={}", eventId, envelope.webhookUrl());
        } catch (RuntimeException ex) {
            // Release lock so Kafka retries (and eventually routes to .DLT in Part 2) can re-attempt delivery
            deduplicationService.release(CONSUMER_GROUP, eventId);
            log.warn("Webhook delivery failed for eventId={}, releasing dedup claim for retry: {}",
                    eventId, ex.getMessage());
            throw ex;
        }
    }

    private String resolveEventId(ConsumerRecord<String, String> record, WebhookEnvelope envelope) {
        Header header = record.headers().lastHeader(EVENT_ID_HEADER);
        if (header != null && header.value() != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        if (envelope.eventId() != null && !envelope.eventId().isBlank()) {
            return envelope.eventId();
        }
        String eventType = envelope.eventType() != null ? envelope.eventType() : "UNKNOWN";
        return record.key() + ":" + eventType;
    }

    private static RestClient buildRestClient() {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(Duration.ofSeconds(5));
        return RestClient.builder()
                .requestFactory(requestFactory)
                .build();
    }
}
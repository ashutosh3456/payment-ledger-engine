package com.payment.ledger.service;

import com.payment.ledger.entity.OutboxEvent;
import com.payment.ledger.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.nio.charset.StandardCharsets;
import org.springframework.kafka.support.SendResult;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxPublisherService {

    private static final int MAX_RETRIES = 5;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${outbox.topic.payment-events:payment-events}")
    private String paymentEventsTopic;

    @Value("${outbox.batch-size:50}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:2000}")
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxEventRepository.findPendingEventsForUpdate(batchSize);
        if (pendingEvents.isEmpty()) {
            return;
        }

        log.info("Outbox poller picked up {} pending event(s)", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            try {
                // Use aggregateId (transactionId) as Kafka key to guarantee partition ordering
                String messageKey = event.getAggregateId().toString();

                // Block up to 5s for broker ack (acks=all) before marking event processed
//                var sendResult = kafkaTemplate
//                        .send(paymentEventsTopic, messageKey, event.getPayload())
//                        .get(5, TimeUnit.SECONDS);

                ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                        paymentEventsTopic,
                        messageKey,
                        event.getPayload()
                );
                producerRecord.headers().add(
                        "X-Event-Id",
                        event.getId().toString().getBytes(StandardCharsets.UTF_8)
                );

                SendResult<String, String> sendResult = kafkaTemplate.send(producerRecord).get(5, TimeUnit.SECONDS);

                RecordMetadata metadata = sendResult.getRecordMetadata();
                long offset = metadata.offset();
                int partition = metadata.partition();

                event.setStatus(OutboxEvent.OutboxStatus.PUBLISHED); // Match your OutboxEvent enum constant
                event.setPublishedAt(OffsetDateTime.now());
                log.info("Published outbox event id={} type={} to topic={} partition={} offset={}",
                        event.getId(),
                        event.getEventType(),
                        paymentEventsTopic,
                        partition,
                        offset);

            } catch (Exception ex) {
                int nextRetry = event.getRetryCount() + 1;
                event.setRetryCount(nextRetry);

                if (nextRetry >= MAX_RETRIES) {
                    event.setStatus(OutboxEvent.OutboxStatus.FAILED); // Match your OutboxEvent enum constant
                    log.error("Outbox event id={} exceeded {} retries; marked FAILED",
                            event.getId(), MAX_RETRIES, ex);
                } else {
                    log.warn("Failed to publish outbox event id={} (attempt {}/{}), will retry",
                            event.getId(), nextRetry, MAX_RETRIES, ex);
                }
            }
        }

        outboxEventRepository.saveAll(pendingEvents);
    }
}
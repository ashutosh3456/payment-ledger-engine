package com.payment.ledger.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class PaymentEventConsumer {

    @KafkaListener(
            topics = "${outbox.topic.payment-events:payment-events}",
            groupId = "ledger-audit-group"
    )
    public void onPaymentEvent(ConsumerRecord<String, String> record) {
        log.info("[KAFKA CONSUMER] Received event key={} partition={} offset={} payload={}",
                record.key(),
                record.partition(),
                record.offset(),
                record.value());
    }
}
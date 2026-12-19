package com.payment.ledger.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

@Slf4j
@Component
public class PaymentDltConsumer {

    @KafkaListener(
            topics = "${app.kafka.payment-events-dlt-topic:payment-events.DLT}",
            groupId = "payment-dlt-monitor-group"
    )
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        try {
            String originalTopic = readStringHeader(record, KafkaHeaders.DLT_ORIGINAL_TOPIC);
            Integer originalPartition = readIntHeader(record, KafkaHeaders.DLT_ORIGINAL_PARTITION);
            Long originalOffset = readLongHeader(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
            String exceptionType = readStringHeader(record, KafkaHeaders.DLT_EXCEPTION_FQCN);
            String exceptionMessage = readStringHeader(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);
            String eventId = readStringHeader(record, "X-Event-Id");

            log.error(
                    "DEAD LETTER RECEIVED | eventId={} | key={} | originalTopic={} | partition={} | offset={} | exception={} | reason={} | payload={}",
                    eventId,
                    record.key(),
                    originalTopic,
                    originalPartition,
                    originalOffset,
                    exceptionType,
                    exceptionMessage,
                    record.value()
            );
        } catch (Exception ex) {
            // Catch inside the DLT listener so a failure never loops back through the shared recoverer
            log.error("Failed while inspecting DLT record at offset={}: {}", record.offset(), ex.getMessage());
        }
    }

    private String readStringHeader(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return "N/A";
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private Integer readIntHeader(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null || header.value().length != Integer.BYTES) {
            return null;
        }
        return ByteBuffer.wrap(header.value()).getInt();
    }

    private Long readLongHeader(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null || header.value().length != Long.BYTES) {
            return null;
        }
        return ByteBuffer.wrap(header.value()).getLong();
    }
}
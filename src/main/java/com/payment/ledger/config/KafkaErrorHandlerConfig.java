package com.payment.ledger.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Slf4j
@Configuration
public class KafkaErrorHandlerConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${app.kafka.payment-events-dlt-topic:payment-events.DLT}") String dltTopic
    ) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> {
                    log.error(
                            "Routing failed record to DLT topic={}, originalTopic={}, partition={}, offset={}, key={}, reason={}",
                            dltTopic,
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            ex.getMessage()
                    );
                    return new TopicPartition(dltTopic, record.partition());
                }
        );

        // Delays: 1s -> 2s -> 4s (7s total elapsed = 1 initial attempt + 3 retries, then DLT)
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxInterval(10000L);
        backOff.setMaxElapsedTime(7000L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // Permanent bad-data errors skip retries and move straight to the DLT
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);

        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn(
                        "Kafka retry deliveryAttempt={} for topic={}, partition={}, offset={}, key={}, error={}",
                        deliveryAttempt,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        record.key(),
                        ex.getMessage()
                )
        );

        return errorHandler;
    }
}
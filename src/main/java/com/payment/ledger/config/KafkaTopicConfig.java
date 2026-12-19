package com.payment.ledger.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic paymentEventsTopic(
            @Value("${outbox.topic.payment-events:payment-events}") String topicName
    ) {
        return TopicBuilder.name(topicName)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Value("${app.kafka.payment-events-dlt-topic:payment-events.DLT}")
    private String paymentEventsDltTopic;

    @Bean
    public NewTopic paymentEventsDltTopic() {
        return TopicBuilder.name(paymentEventsDltTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
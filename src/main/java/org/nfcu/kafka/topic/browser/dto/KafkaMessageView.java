package org.nfcu.kafka.topic.browser.dto;

public record KafkaMessageView(
        String topic,
        int partition,
        long offset,
        String key,
        String value,
        long timestamp
) {
}

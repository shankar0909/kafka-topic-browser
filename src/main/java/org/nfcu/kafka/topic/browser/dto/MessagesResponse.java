package org.nfcu.kafka.topic.browser.dto;

import java.util.List;

public record MessagesResponse(
        String topic,
        int count,
        List<KafkaMessageView> messages
) {
}

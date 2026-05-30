package org.nfcu.kafka.topic.browser.dto;

import java.util.List;

public record LiveCaptureStatusResponse(
        boolean running,
        String topic,
        int count,
        int maxMessages,
        List<KafkaMessageView> messages
) {
}

package org.nfcu.kafka.topic.browser.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record LiveCaptureStartRequest(
        @NotBlank String topic,
        @Min(1) @Max(5000) int maxMessages
) {
}

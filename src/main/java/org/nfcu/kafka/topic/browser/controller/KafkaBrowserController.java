package org.nfcu.kafka.topic.browser.controller;

import jakarta.validation.Valid;
import org.nfcu.kafka.topic.browser.dto.FetchMessagesRequest;
import org.nfcu.kafka.topic.browser.dto.LiveCaptureStartRequest;
import org.nfcu.kafka.topic.browser.dto.LiveCaptureStatusResponse;
import org.nfcu.kafka.topic.browser.dto.MessagesResponse;
import org.nfcu.kafka.topic.browser.service.KafkaFetchService;
import org.nfcu.kafka.topic.browser.service.LiveCaptureService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/browser")
public class KafkaBrowserController {

    private final KafkaFetchService fetchService;
    private final LiveCaptureService liveCaptureService;

    public KafkaBrowserController(KafkaFetchService fetchService,
                                  LiveCaptureService liveCaptureService) {
        this.fetchService = fetchService;
        this.liveCaptureService = liveCaptureService;
    }

    @PostMapping("/fetch")
    public MessagesResponse fetchExistingMessages(@Valid @RequestBody FetchMessagesRequest request) {
        return fetchService.fetchExistingMessages(request.topic(), request.maxMessages());
    }

    @PostMapping("/live/start")
    public LiveCaptureStatusResponse startLiveCapture(@Valid @RequestBody LiveCaptureStartRequest request) {
        return liveCaptureService.start(request.topic(), request.maxMessages());
    }

    @GetMapping("/live/messages")
    public LiveCaptureStatusResponse liveMessages() {
        return liveCaptureService.snapshot();
    }

    @PostMapping("/live/stop")
    public LiveCaptureStatusResponse stopLiveCapture() {
        return liveCaptureService.stop();
    }
}

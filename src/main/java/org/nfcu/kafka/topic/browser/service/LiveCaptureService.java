package org.nfcu.kafka.topic.browser.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.nfcu.kafka.topic.browser.config.KafkaBrowserProperties;
import org.nfcu.kafka.topic.browser.dto.KafkaMessageView;
import org.nfcu.kafka.topic.browser.dto.LiveCaptureStatusResponse;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class LiveCaptureService {

    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);

    private final ConsumerFactory<String, Object> consumerFactory;
    private final KafkaBrowserProperties properties;
    private final KafkaRecordMapper recordMapper;
    private final ExecutorService executorService = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "kafka-live-capture");
        thread.setDaemon(true);
        return thread;
    });

    private final Object monitor = new Object();
    private final List<KafkaMessageView> messages = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile String topic;
    private volatile int maxMessages;
    private volatile Consumer<String, Object> activeConsumer;
    private volatile Future<?> worker;

    public LiveCaptureService(ConsumerFactory<String, Object> consumerFactory,
                              KafkaBrowserProperties properties,
                              KafkaRecordMapper recordMapper) {
        this.consumerFactory = consumerFactory;
        this.properties = properties;
        this.recordMapper = recordMapper;
    }

    public LiveCaptureStatusResponse start(String requestedTopic, int requestedMaxMessages) {
        String normalizedTopic = normalizeTopic(requestedTopic);
        int sanitizedMaxMessages = sanitizeMaxMessages(requestedMaxMessages);

        stop();

        synchronized (monitor) {
            messages.clear();
            topic = normalizedTopic;
            maxMessages = sanitizedMaxMessages;
        }

        CompletableFuture<Void> ready = new CompletableFuture<>();
        running.set(true);
        worker = executorService.submit(() -> captureLoop(normalizedTopic, sanitizedMaxMessages, ready));
        waitUntilReady(ready);
        return snapshot();
    }

    public LiveCaptureStatusResponse stop() {
        running.set(false);
        Consumer<String, Object> consumer = activeConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }
        Future<?> currentWorker = worker;
        if (currentWorker != null) {
            currentWorker.cancel(true);
        }
        return snapshot();
    }

    public LiveCaptureStatusResponse snapshot() {
        synchronized (monitor) {
            return new LiveCaptureStatusResponse(
                    running.get(),
                    topic,
                    messages.size(),
                    maxMessages,
                    List.copyOf(messages)
            );
        }
    }

    private void captureLoop(String captureTopic, int captureMaxMessages, CompletableFuture<Void> ready) {
        String groupId = properties.getGroupIdPrefix() + "-live-" + UUID.randomUUID();

        try (Consumer<String, Object> consumer = consumerFactory.createConsumer(groupId, "live")) {
            activeConsumer = consumer;

            List<TopicPartition> partitions = partitionsFor(consumer, captureTopic);
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            ready.complete(null);

            while (running.get()) {
                var records = consumer.poll(Duration.ofMillis(properties.getLivePollMs()));
                if (records.isEmpty()) {
                    continue;
                }

                synchronized (monitor) {
                    for (var record : records) {
                        if (messages.size() >= captureMaxMessages) {
                            running.set(false);
                            break;
                        }
                        messages.add(recordMapper.toView(record));
                    }
                    if (messages.size() >= captureMaxMessages) {
                        running.set(false);
                    }
                }
            }
        } catch (WakeupException ignored) {
            // Expected when user stops live capture.
            ready.complete(null);
        } catch (Exception exception) {
            ready.completeExceptionally(exception);
            throw new IllegalStateException(exception);
        } finally {
            activeConsumer = null;
            running.set(false);
        }
    }

    private void waitUntilReady(CompletableFuture<Void> ready) {
        try {
            ready.get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while starting live capture", exception);
        } catch (ExecutionException exception) {
            stop();
            throw new IllegalStateException("Unable to start live capture: " + exception.getCause().getMessage(), exception.getCause());
        } catch (TimeoutException exception) {
            stop();
            throw new IllegalStateException("Timed out while starting live capture", exception);
        }
    }

    private List<TopicPartition> partitionsFor(Consumer<String, Object> consumer, String topic) {
        List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
        if (partitionInfos == null || partitionInfos.isEmpty()) {
            throw new IllegalArgumentException("Topic not found or no partitions available: " + topic);
        }
        return partitionInfos.stream()
                .map(partition -> new TopicPartition(topic, partition.partition()))
                .toList();
    }

    private String normalizeTopic(String topic) {
        if (!StringUtils.hasText(topic)) {
            throw new IllegalArgumentException("Topic is required");
        }
        return topic.trim();
    }

    private int sanitizeMaxMessages(int requestedMaxMessages) {
        if (requestedMaxMessages <= 0) {
            return 100;
        }
        return Math.min(requestedMaxMessages, properties.getMaxAllowedMessages());
    }
}

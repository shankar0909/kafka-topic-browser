package org.nfcu.kafka.topic.browser.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.nfcu.kafka.topic.browser.config.KafkaBrowserProperties;
import org.nfcu.kafka.topic.browser.dto.KafkaMessageView;
import org.nfcu.kafka.topic.browser.dto.MessagesResponse;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class KafkaFetchService {

    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);

    private final ConsumerFactory<String, Object> consumerFactory;
    private final KafkaBrowserProperties properties;
    private final KafkaRecordMapper recordMapper;

    public KafkaFetchService(ConsumerFactory<String, Object> consumerFactory,
                             KafkaBrowserProperties properties,
                             KafkaRecordMapper recordMapper) {
        this.consumerFactory = consumerFactory;
        this.properties = properties;
        this.recordMapper = recordMapper;
    }

    public MessagesResponse fetchExistingMessages(String topic, int requestedMaxMessages) {
        String normalizedTopic = normalizeTopic(topic);
        int maxMessages = sanitizeMaxMessages(requestedMaxMessages);
        String groupId = properties.getGroupIdPrefix() + "-fetch-" + UUID.randomUUID();

        try (Consumer<String, Object> consumer = consumerFactory.createConsumer(groupId, "fetch")) {
            List<TopicPartition> partitions = partitionsFor(consumer, normalizedTopic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            List<KafkaMessageView> messages = new ArrayList<>(maxMessages);
            int emptyPolls = 0;

            while (messages.size() < maxMessages && emptyPolls < properties.getFetchMaxEmptyPolls()) {
                var records = consumer.poll(POLL_TIMEOUT);
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (var record : records) {
                    messages.add(recordMapper.toView(record));
                    if (messages.size() >= maxMessages) {
                        break;
                    }
                }
            }

            return new MessagesResponse(normalizedTopic, messages.size(), messages);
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

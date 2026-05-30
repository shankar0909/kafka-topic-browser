package org.nfcu.kafka.topic.browser.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.nfcu.kafka.topic.browser.dto.KafkaMessageView;
import org.springframework.stereotype.Component;

@Component
public class KafkaRecordMapper {

    public KafkaMessageView toView(ConsumerRecord<String, Object> record) {
        return new KafkaMessageView(
                record.topic(),
                record.partition(),
                record.offset(),
                stringify(record.key()),
                stringify(record.value()),
                record.timestamp()
        );
    }

    private String stringify(Object value) {
        if (value == null) {
            return null;
        }
        return value.toString();
    }
}

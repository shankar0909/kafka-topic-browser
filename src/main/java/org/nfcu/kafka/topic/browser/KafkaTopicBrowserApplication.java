package org.nfcu.kafka.topic.browser;

import org.nfcu.kafka.topic.browser.config.KafkaBrowserProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(KafkaBrowserProperties.class)
public class KafkaTopicBrowserApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaTopicBrowserApplication.class, args);
    }
}

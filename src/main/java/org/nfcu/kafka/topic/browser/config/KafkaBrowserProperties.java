package org.nfcu.kafka.topic.browser.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "kafka-browser")
public class KafkaBrowserProperties {

    /** Prefix used for generated short-lived consumer group ids. */
    private String groupIdPrefix = "kafka-topic-browser";

    /** Max records a user can request from UI. */
    @Min(1)
    @Max(5000)
    private int maxAllowedMessages = 500;

    /** Poll interval for live capture worker. */
    @Min(100)
    @Max(10000)
    private long livePollMs = 1000;

    /** Max empty polls for one-shot fetch before returning. */
    @Min(1)
    @Max(10)
    private int fetchMaxEmptyPolls = 2;

    public String getGroupIdPrefix() {
        return groupIdPrefix;
    }

    public void setGroupIdPrefix(String groupIdPrefix) {
        this.groupIdPrefix = groupIdPrefix;
    }

    public int getMaxAllowedMessages() {
        return maxAllowedMessages;
    }

    public void setMaxAllowedMessages(int maxAllowedMessages) {
        this.maxAllowedMessages = maxAllowedMessages;
    }

    public long getLivePollMs() {
        return livePollMs;
    }

    public void setLivePollMs(long livePollMs) {
        this.livePollMs = livePollMs;
    }

    public int getFetchMaxEmptyPolls() {
        return fetchMaxEmptyPolls;
    }

    public void setFetchMaxEmptyPolls(int fetchMaxEmptyPolls) {
        this.fetchMaxEmptyPolls = fetchMaxEmptyPolls;
    }
}

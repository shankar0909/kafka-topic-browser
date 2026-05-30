# Kafka Topic Browser v16

A simple Spring Boot utility UI packaged as a single runnable JAR.

It has two clear modes:

1. **Fetch Existing Messages** - one-time fetch from the earliest available offsets, capped by Max Messages.
2. **Live Capture** - starts from the end of the topic and captures only messages published after capture starts.

Kafka broker, security, and Schema Registry settings come from Spring profile YAML files.

## Run

```bash
mvn clean package
java -jar target/kafka-topic-browser-16.0.0.jar --spring.profiles.active=local
```

Open:

```text
http://localhost:8080
```

## Profiles

Included examples:

```text
application-local.yml
application-sdbx.yml
application-intg.yml
```

Use one active profile:

```bash
java -jar target/kafka-topic-browser-16.0.0.jar --spring.profiles.active=sdbx
```

## UI fields

```text
Topic
Mode: Fetch Existing Messages | Live Capture
Max Messages
```

## Mode behavior

### Fetch Existing Messages

- Creates a short-lived Kafka consumer.
- Assigns all topic partitions.
- Seeks to earliest available offsets.
- Reads records until Max Messages is reached or no more records are returned.
- Closes the consumer.
- Does not commit offsets.

### Live Capture

- Creates a background consumer.
- Assigns all topic partitions.
- Seeks to end first.
- Captures only records produced after Start Capture.
- UI polls the backend every second.
- Stop Capture closes the consumer.
- Does not commit offsets.

## Avro / Schema Registry

The default YAML uses Spring Kafka `ErrorHandlingDeserializer` with delegates:

```yaml
spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
spring.deserializer.value.delegate.class: io.confluent.kafka.serializers.KafkaAvroDeserializer
```

For non-Avro topics, change the value delegate to `StringDeserializer`.

## Notes

- This utility intentionally uses temporary consumer group IDs per operation.
- It does not interfere with real application consumer groups.
- It is designed for tester/support visibility, not high-volume ingestion.


## v16 fix

This version explicitly builds the Spring Kafka `ConsumerFactory` from `spring.kafka.*` profile YAML and then forces the safe deserializer chain:

- `ErrorHandlingDeserializer` for key/value
- `StringDeserializer` delegate for keys
- `KafkaAvroDeserializer` delegate for values

This avoids `Failed to construct kafka consumer` problems caused by missing or misplaced delegate deserializer properties in YAML.

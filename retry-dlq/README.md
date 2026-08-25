# Pattern 3: Retry + Dead Letter Queue (DLQ)

## Goal

Handle transient failures with **exponential backoff retries**, and route permanently failed messages to a **DLQ** for manual inspection.

## Pre-setup Provided

| Component | Purpose |
|-----------|---------|
| `orders.events.retry` topic | Retry destination (created in `KafkaTopicConfig`) |
| `orders.events.dlq` topic | Final dead-letter destination |
| Manual ack consumer | Safe retry without losing offset |
| `application.yml` topic names | `kafka.topics.orders-retry`, `kafka.topics.orders-dlq` |

## Your Task

Add a `DefaultErrorHandler` with `FixedBackOff` or `ExponentialBackOff` in `KafkaConsumerConfig.java`:

```java
@Bean
public DefaultErrorHandler retryErrorHandler(
        @Value("${kafka.topics.orders-retry}") String retryTopic,
        @Value("${kafka.topics.orders-dlq}") String dlqTopic,
        KafkaTemplate<String, OrderEvent> kafkaTemplate) {

    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
            kafkaTemplate,
            (record, ex) -> new TopicPartition(dlqTopic, record.partition())
    );

    FixedBackOff backOff = new FixedBackOff(2000L, 3); // 2s delay, 3 retries
    return new DefaultErrorHandler(recoverer, backOff);
}
```

Then wire it:

```java
factory.setCommonErrorHandler(retryErrorHandler(...));
```

## Required Imports

```java
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
```

## Test

1. Throw an exception in `processOrderEvent()` for a specific customerId.
2. Observe retries in logs.
3. After max retries, verify message lands in `orders.events.dlq` via Kafka UI.

## Diagram

```
orders.events
      │
      ▼ (processing fails)
  Retry 1 ──wait 2s──► Retry 2 ──wait 2s──► Retry 3
                                                  │
                                           still fails
                                                  │
                                                  ▼
                                         orders.events.dlq
```

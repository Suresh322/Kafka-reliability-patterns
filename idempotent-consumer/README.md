# Pattern 2: Idempotent Consumer

## Goal

Ensure consumers **never process the same event twice**, even if Kafka redelivers (at-least-once delivery).

## Pre-setup Provided

| Component | Purpose |
|-----------|---------|
| `ProcessedEvent` entity | Stores `eventId` + `consumerGroup` + `processedAt` |
| `ProcessedEventRepository` | `existsByEventId(UUID)` for dedup check |
| `OrderEvent.eventId()` | Unique ID per published event |

## Your Task

Uncomment and complete the TODO blocks in `OrderEventConsumer.java`:

```java
// 1. Before processing — skip duplicates
if (processedEventRepository.existsByEventId(event.eventId())) {
    log.warn("Duplicate event skipped: {}", event.eventId());
    acknowledgment.acknowledge();
    return;
}

// 2. After successful processing — record eventId
processedEventRepository.save(ProcessedEvent.builder()
        .eventId(event.eventId())
        .consumerGroup("order-service-group")
        .build());
```

## Alternative: Redis

Replace DB lookup with Redis `SETNX event:{eventId} 1 EX 86400` for faster dedup at scale.

## Test

1. Publish an order event.
2. Manually reset consumer offset in Kafka UI to re-read the same message.
3. Verify the second delivery is skipped (check logs + `processed_events` table).

## Diagram

```
Consumer receives event
        │
        ▼
  eventId in DB? ──yes──► ack & skip
        │
       no
        ▼
  process business logic
        │
        ▼
  save eventId to DB
        │
        ▼
       ack
```

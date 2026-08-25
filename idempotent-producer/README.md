# Pattern 1: Idempotent Producer

## Goal

Guarantee **no duplicate messages** on the broker when the producer retries due to network failures or broker timeouts.

## Already Configured

| Setting | Value | File |
|---------|-------|------|
| `enable.idempotence` | `true` | `KafkaProducerConfig.java`, `application.yml` |
| `acks` | `all` | Producer config |
| `retries` | `3` | Producer config |
| `max.in.flight.requests.per.connection` | `5` | Producer config |

## How It Works

Kafka assigns each producer a **Producer ID (PID)** and tracks a **sequence number per partition**.  
On retry, the broker deduplicates using `(PID, sequence, partition)`.

## Files to Study

- `src/main/java/com/kafka/patterns/config/KafkaProducerConfig.java`
- `src/main/java/com/kafka/patterns/producer/OrderEventProducer.java`
- `src/main/resources/application.yml` → `spring.kafka.producer`

## Exercise

1. Start Docker + app, create an order via Swagger.
2. Open Kafka UI (http://localhost:8081) → topic `orders.events`.
3. Simulate producer retry: temporarily stop Kafka, send order, restart Kafka — observe no duplicates.

## Diagram

```
Producer (PID=123)                Kafka Broker
     │                                 │
     │── seq=0, msg=A ──────────────►│ stored
     │── seq=0, msg=A (retry) ──────►│ deduplicated ✓
     │── seq=1, msg=B ──────────────►│ stored
```

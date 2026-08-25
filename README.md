# Kafka Reliable Patterns Practice

This repository demonstrates **production-grade Kafka design patterns** using Spring Boot and Kafka.  
It covers idempotence, error handling, retries, Dead Letter Queues (DLQ), and the Outbox pattern.

---

## Patterns Implemented

| # | Pattern | Status | Where to implement |
|---|---------|--------|-------------------|
| 1 | Idempotent Producer | Pre-configured | `KafkaProducerConfig`, `OrderEventProducer` |
| 2 | Idempotent Consumer | TODO | `OrderEventConsumer`, `ProcessedEvent` |
| 3 | Retry + DLQ | TODO | `KafkaConsumerConfig`, retry/DLQ topics |
| 4 | Outbox Pattern | Scaffold ready | `OrderService.createOrderWithOutbox`, `OutboxPublisher` |

---

## Tech Stack

- Java 21
- Spring Boot 3.3.x
- Apache Kafka (Confluent 7.6)
- PostgreSQL 16
- Docker Compose
- SpringDoc OpenAPI (Swagger UI)

---

## Quick Start

### 1. Start infrastructure

```bash
docker compose up -d
```

Services:

| Service | URL / Port |
|---------|------------|
| Kafka broker | `localhost:9092` |
| Zookeeper | `localhost:2181` |
| Kafka UI | http://localhost:8081 |
| PostgreSQL | `localhost:5432` (db: `kafka-db`, user: `postgres`, pass: `admin`) |

### 2. Run the application

```bash
mvn spring-boot:run
```

### 3. Open Swagger UI

http://localhost:8080/swagger-ui.html

### 4. Create an order (publishes Kafka event)

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-001","productId":"prod-laptop","quantity":1,"amount":999.99}'
```

---

## Project Structure

```
kafka-reliability-patterns/
├── docker-compose.yml          # Zookeeper, Kafka, Kafka UI, PostgreSQL
├── pom.xml
├── src/main/java/com/kafka/patterns/
│   ├── config/                 # Kafka producer/consumer, topics, Swagger
│   ├── controller/             # REST API (Swagger)
│   ├── service/                # Order business logic
│   ├── producer/               # OrderEventProducer
│   ├── consumer/               # OrderEventConsumer (implement patterns here)
│   ├── outbox/                 # OutboxPublisher scheduler
│   ├── entity/                 # Order, ProcessedEvent, OutboxEvent
│   ├── dto/                    # CreateOrderRequest, OrderResponse
│   ├── event/                  # OrderEvent record
│   └── repository/             # JPA repositories
├── idempotent-producer/        # Pattern 1 guide
├── idempotent-consumer/        # Pattern 2 guide
├── retry-dlq/                  # Pattern 3 guide
└── outbox-pattern/             # Pattern 4 guide
```

---

## Kafka Topics (auto-created on startup)

| Topic | Purpose |
|-------|---------|
| `orders.events` | Main order events |
| `orders.events.retry` | Retry topic (Pattern 3) |
| `orders.events.dlq` | Dead Letter Queue (Pattern 3) |

---

## Pattern Diagrams

### 1. Idempotent Producer

```mermaid
sequenceDiagram
    participant API as OrderController
    participant Svc as OrderService
    participant Prod as OrderEventProducer
    participant K as Kafka

    API->>Svc: createOrder()
    Svc->>Prod: publish(OrderEvent)
    Note over Prod,K: enable.idempotence=true<br/>acks=all, retries=3
    Prod->>K: send (partition key = orderId)
    K-->>Prod: ack (no duplicates on retry)
```

### 2. Idempotent Consumer

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as OrderEventConsumer
    participant DB as processed_events

    K->>C: deliver OrderEvent
    C->>DB: existsByEventId(eventId)?
    alt already processed
        C->>K: ack (skip)
    else new event
        C->>C: processOrderEvent()
        C->>DB: save ProcessedEvent
        C->>K: ack
    end
```

### 3. Retry + DLQ

```mermaid
flowchart LR
    A[orders.events] -->|fail| B[orders.events.retry]
    B -->|backoff retry| A
    B -->|max retries exceeded| C[orders.events.dlq]
```

### 4. Outbox Pattern

```mermaid
sequenceDiagram
    participant API as OrderController
    participant Svc as OrderService
    participant DB as PostgreSQL
    participant Pub as OutboxPublisher
    participant K as Kafka

    API->>Svc: createOrderWithOutbox()
    Svc->>DB: BEGIN TX
    Svc->>DB: INSERT orders
    Svc->>DB: INSERT outbox_events (PENDING)
    Svc->>DB: COMMIT
    loop every 5s
        Pub->>DB: SELECT pending outbox rows
        Pub->>K: publish event
        Pub->>DB: UPDATE status=PUBLISHED
    end
```

---

## Learning Path

Work through each pattern folder in order:

1. [idempotent-producer/README.md](idempotent-producer/README.md) — already configured; experiment with retries
2. [idempotent-consumer/README.md](idempotent-consumer/README.md) — uncomment TODO blocks in consumer
3. [retry-dlq/README.md](retry-dlq/README.md) — add `DefaultErrorHandler` with backoff
4. [outbox-pattern/README.md](outbox-pattern/README.md) — use `POST /api/orders/outbox`

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/orders` | Create order + direct Kafka publish |
| POST | `/api/orders/outbox` | Create order + outbox (Pattern 4) |
| GET | `/swagger-ui.html` | Swagger UI |
| GET | `/api-docs` | OpenAPI JSON |

# Pattern 4: Outbox Pattern

## Goal

Atomically persist business data **and** the intent to publish an event in a **single DB transaction**, then publish to Kafka asynchronously.

## Pre-setup Provided

| Component | Purpose |
|-----------|---------|
| `OutboxEvent` entity | `aggregateId`, `payload`, `status`, timestamps |
| `OutboxRepository` | Query pending events |
| `OutboxPublisher` | `@Scheduled` poller (every 5s) |
| `POST /api/orders/outbox` | Endpoint using outbox flow |
| `OrderService.createOrderWithOutbox()` | TX: save Order + OutboxEvent |

## How It Works

```
┌─────────────────────────────────────┐
│         Single DB Transaction        │
│  INSERT orders                       │
│  INSERT outbox_events (PENDING)      │
└─────────────────────────────────────┘
                  │
                  ▼ (async, OutboxPublisher)
         publish to orders.events
                  │
                  ▼
         UPDATE outbox status=PUBLISHED
```

## Your Task

1. Call `POST /api/orders/outbox` instead of `POST /api/orders`.
2. Watch `outbox_events` table — status moves from `PENDING` → `PUBLISHED`.
3. Verify event appears in Kafka UI on `orders.events`.
4. (Optional) Add idempotency: check `eventId` before republishing on crash recovery.

## Test Scenarios

| Scenario | Expected |
|----------|----------|
| App crashes after DB commit, before publish | OutboxPublisher republishes on restart |
| Kafka down during publish | Row stays PENDING; retried on next poll |
| Duplicate poll | Use eventId dedup in publisher |

## Files to Study

- `entity/OutboxEvent.java`
- `outbox/OutboxPublisher.java`
- `service/OrderService.java` → `createOrderWithOutbox()`
- `controller/OrderController.java` → `POST /outbox`

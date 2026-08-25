package com.kafka.patterns.event;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Kafka event payload for order lifecycle messages.
 * Used as the value type for all order-related topics.
 */
public record OrderEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal amount,
        OrderEventType eventType,
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
        Instant timestamp
) {
    public static OrderEvent created(
            UUID orderId,
            String customerId,
            String productId,
            int quantity,
            BigDecimal amount
    ) {
        return new OrderEvent(
                UUID.randomUUID(),
                orderId,
                customerId,
                productId,
                quantity,
                amount,
                OrderEventType.ORDER_CREATED,
                Instant.now()
        );
    }
}

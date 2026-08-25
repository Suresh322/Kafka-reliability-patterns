package com.kafka.patterns.dto;

import com.kafka.patterns.entity.OrderStatus;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Schema(description = "Order creation response including published event metadata")
public class OrderResponse {

    @Schema(description = "Persisted order ID")
    private UUID orderId;

    @Schema(description = "Kafka event ID (for idempotent consumer tracking)")
    private UUID eventId;

    @Schema(description = "Customer identifier")
    private String customerId;

    @Schema(description = "Product identifier")
    private String productId;

    private int quantity;
    private BigDecimal amount;
    private OrderStatus status;

    @Schema(description = "Kafka topic the event was sent to")
    private String topic;

    private Instant createdAt;
}

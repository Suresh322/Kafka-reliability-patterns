package com.kafka.patterns.controller;

import com.kafka.patterns.dto.CreateOrderRequest;
import com.kafka.patterns.dto.OrderResponse;
import com.kafka.patterns.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Tag(name = "Orders", description = "Create orders and publish Kafka events")
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    @Operation(
            summary = "Create order and publish event",
            description = "Persists order to PostgreSQL and publishes OrderEvent to Kafka (idempotent producer)"
    )
    @ApiResponse(responseCode = "201", description = "Order created and event published")
    public ResponseEntity<OrderResponse> createOrder(@Valid @RequestBody CreateOrderRequest request) {
        OrderResponse response = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @PostMapping("/outbox")
    @Operation(
            summary = "Create order using Outbox pattern",
            description = "Persists order + outbox row in one transaction; OutboxPublisher sends to Kafka"
    )
    @ApiResponse(responseCode = "201", description = "Order created; event pending in outbox")
    public ResponseEntity<OrderResponse> createOrderWithOutbox(@Valid @RequestBody CreateOrderRequest request) {
        OrderResponse response = orderService.createOrderWithOutbox(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }
}

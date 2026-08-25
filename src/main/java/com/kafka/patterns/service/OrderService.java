package com.kafka.patterns.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.patterns.dto.CreateOrderRequest;
import com.kafka.patterns.dto.OrderResponse;
import com.kafka.patterns.entity.Order;
import com.kafka.patterns.entity.OrderStatus;
import com.kafka.patterns.entity.OutboxEvent;
import com.kafka.patterns.entity.OutboxStatus;
import com.kafka.patterns.event.OrderEvent;
import com.kafka.patterns.producer.OrderEventProducer;
import com.kafka.patterns.repository.OrderRepository;
import com.kafka.patterns.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final OrderEventProducer orderEventProducer;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    /**
     * Default flow: save order + publish directly (uses idempotent producer).
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        Order order = orderRepository.save(Order.builder()
                .customerId(request.getCustomerId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .amount(request.getAmount())
                .status(OrderStatus.CONFIRMED)
                .build());

        OrderEvent event = OrderEvent.created(
                order.getId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getAmount()
        );

        orderEventProducer.publish(event).join();

        return toResponse(order, event);
    }

    /**
     * Outbox pattern flow (Pattern 4): save order + outbox row in one transaction.
     * OutboxPublisher polls and publishes asynchronously.
     */
    @Transactional
    public OrderResponse createOrderWithOutbox(CreateOrderRequest request) {
        Order order = orderRepository.save(Order.builder()
                .customerId(request.getCustomerId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .amount(request.getAmount())
                .status(OrderStatus.CONFIRMED)
                .build());

        OrderEvent event = OrderEvent.created(
                order.getId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getAmount()
        );

        try {
            outboxRepository.save(OutboxEvent.builder()
                    .aggregateId(order.getId())
                    .eventType(event.eventType().name())
                    .payload(objectMapper.writeValueAsString(event))
                    .status(OutboxStatus.PENDING)
                    .build());
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize order event for outbox", ex);
        }

        return toResponse(order, event);
    }

    private OrderResponse toResponse(Order order, OrderEvent event) {
        return OrderResponse.builder()
                .orderId(order.getId())
                .eventId(event.eventId())
                .customerId(order.getCustomerId())
                .productId(order.getProductId())
                .quantity(order.getQuantity())
                .amount(order.getAmount())
                .status(order.getStatus())
                .topic(ordersTopic)
                .createdAt(order.getCreatedAt())
                .build();
    }
}

package com.kafka.patterns.producer;

import com.kafka.patterns.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes OrderEvent to Kafka using an idempotent producer (Pattern 1).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> orderEventKafkaTemplate;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    public CompletableFuture<SendResult<String, OrderEvent>> publish(OrderEvent event) {
        log.info("Publishing order event: eventId={}, orderId={}, type={}",
                event.eventId(), event.orderId(), event.eventType());

        return orderEventKafkaTemplate.send(ordersTopic, event.orderId().toString(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish event {}: {}", event.eventId(), ex.getMessage());
                    } else {
                        log.debug("Event {} published to partition {}",
                                event.eventId(),
                                result.getRecordMetadata().partition());
                    }
                });
    }
}

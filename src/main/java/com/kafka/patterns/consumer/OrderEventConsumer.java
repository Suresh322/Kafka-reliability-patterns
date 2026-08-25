package com.kafka.patterns.consumer;

import com.kafka.patterns.event.OrderEvent;
import com.kafka.patterns.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Baseline consumer — implement pattern logic in the marked TODO sections.
 *
 * Pattern 2 (Idempotent Consumer): deduplicate using ProcessedEventRepository
 * Pattern 3 (Retry + DLQ): throw on failure; wire error handler in KafkaConsumerConfig
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final ProcessedEventRepository processedEventRepository;

    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "orderEventListenerContainerFactory"
    )
    public void consume(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment
    ) {
        log.info("Received event: eventId={}, orderId={}, topic={}, partition={}, offset={}",
                event.eventId(), event.orderId(), topic, partition, offset);

        // TODO Pattern 2 — Idempotent Consumer:
        // if (processedEventRepository.existsByEventId(event.eventId())) {
        //     log.warn("Duplicate event skipped: {}", event.eventId());
        //     acknowledgment.acknowledge();
        //     return;
        // }

        try {
            processOrderEvent(event);

            // TODO Pattern 2 — record successful processing:
            // processedEventRepository.save(ProcessedEvent.builder()
            //         .eventId(event.eventId())
            //         .consumerGroup("order-service-group")
            //         .build());

            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("Error processing event {}: {}", event.eventId(), ex.getMessage());
            // TODO Pattern 3 — Retry + DLQ: rethrow or use error handler
            throw ex;
        }
    }

    private void processOrderEvent(OrderEvent event) {
        log.info("Processing order event: orderId={}, customer={}, amount={}",
                event.orderId(), event.customerId(), event.amount());
        // Your business logic here (e.g. update inventory, send notification)
    }
}

package com.kafka.patterns.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.patterns.entity.OutboxEvent;
import com.kafka.patterns.entity.OutboxStatus;
import com.kafka.patterns.event.OrderEvent;
import com.kafka.patterns.producer.OrderEventProducer;
import com.kafka.patterns.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Outbox publisher (Pattern 4) — polls pending outbox rows and publishes to Kafka.
 * Enable by switching OrderService to use saveWithOutbox() instead of direct publish.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;
    private final OrderEventProducer orderEventProducer;
    private final ObjectMapper objectMapper;

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:5000}")
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxRepository.findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING);
        if (pending.isEmpty()) {
            return;
        }

        log.debug("Publishing {} pending outbox events", pending.size());

        for (OutboxEvent outbox : pending) {
            try {
                OrderEvent event = objectMapper.readValue(outbox.getPayload(), OrderEvent.class);
                orderEventProducer.publish(event).join();

                outbox.setStatus(OutboxStatus.PUBLISHED);
                outbox.setPublishedAt(Instant.now());
                outboxRepository.save(outbox);
            } catch (JsonProcessingException ex) {
                log.error("Invalid outbox payload id={}: {}", outbox.getId(), ex.getMessage());
                outbox.setStatus(OutboxStatus.FAILED);
                outboxRepository.save(outbox);
            } catch (Exception ex) {
                log.error("Failed to publish outbox id={}: {}", outbox.getId(), ex.getMessage());
            }
        }
    }
}

package com.kafka.patterns.entity;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

/**
 * Tracks processed event IDs for idempotent consumer deduplication.
 * Implement dedup logic in OrderEventConsumer using this table.
 */
@Entity
@Table(name = "processed_events", indexes = {
        @Index(name = "idx_processed_event_id", columnList = "eventId", unique = true)
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProcessedEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID eventId;

    @Column(nullable = false)
    private String consumerGroup;

    @Column(nullable = false, updatable = false)
    @Builder.Default
    private Instant processedAt = Instant.now();
}

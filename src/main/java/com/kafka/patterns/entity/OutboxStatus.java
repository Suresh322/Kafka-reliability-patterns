package com.kafka.patterns.entity;

public enum OutboxStatus {
    PENDING,
    PUBLISHED,
    FAILED
}

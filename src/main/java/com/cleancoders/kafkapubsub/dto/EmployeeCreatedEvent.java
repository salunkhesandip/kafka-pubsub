package com.cleancoders.kafkapubsub.dto;

import java.time.Instant;

/**
 * Domain event published to the Kafka topic whenever a new employee is created.
 *
 * <p>Every consumer group bound to the topic (NotificationConsumer, AuditConsumer)
 * receives this event independently — neither consumer is aware of the other.
 */
public record EmployeeCreatedEvent(

        /** Unique identifier for this event instance. */
        String eventId,

        /** Always {@code "EMPLOYEE_CREATED"}. */
        String eventType,

        /** UTC timestamp when the event occurred. */
        Instant occurredAt,

        /** Business identifier of the newly created employee. */
        String employeeId,

        String name,
        String email,
        String department
) {}

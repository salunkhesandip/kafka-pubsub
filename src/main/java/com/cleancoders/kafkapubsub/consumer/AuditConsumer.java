package com.cleancoders.kafkapubsub.consumer;

import com.cleancoders.kafkapubsub.config.KafkaConfig;
import com.cleancoders.kafkapubsub.dto.EmployeeCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Audit Consumer (Subscriber).
 *
 * <p>Listens on the {@code employee.events} topic as the {@code audit-group}
 * consumer group. Because each consumer group receives its own copy of every
 * message, this consumer operates fully independently of {@link NotificationConsumer}.
 *
 * <p>Responsibility: write a structured audit record for every employee lifecycle
 * event. In production this would persist to an audit database or SIEM.
 */
@Component
public class AuditConsumer {

    private static final Logger log = LoggerFactory.getLogger(AuditConsumer.class);

    @KafkaListener(topics = KafkaConfig.TOPIC_NAME, groupId = KafkaConfig.AUDIT_GROUP)
    public void handleEmployeeCreated(EmployeeCreatedEvent event) {
        log.info("[AUDIT] Event received — type='{}', eventId='{}', employeeId='{}', occurredAt='{}'",
                event.eventType(), event.eventId(), event.employeeId(), event.occurredAt());

        // TODO: persist to audit store (e.g., database table, Elasticsearch index)
        writeAuditRecord(event);

        log.info("[AUDIT] Audit record written for eventId='{}'", event.eventId());
    }

    private void writeAuditRecord(EmployeeCreatedEvent event) {
        // Simulated — replace with real persistence logic
        log.debug("[AUDIT] (stub) audit record written: {}", event);
    }
}

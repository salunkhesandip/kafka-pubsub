package com.cleancoders.kafkapubsub.publisher;

import com.cleancoders.kafkapubsub.config.KafkaConfig;
import com.cleancoders.kafkapubsub.dto.EmployeeCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publisher (Producer) that sends {@link EmployeeCreatedEvent} messages to the
 * Kafka topic.
 *
 * <p>Each consumer group subscribed to the topic receives the message independently —
 * the publisher has no knowledge of its consumers.
 *
 * <p>The employee ID is used as the message key so that all events for the same
 * employee are always written to the same partition, preserving ordering guarantees.
 *
 * <p>Uses {@code KafkaTemplate<String, Object>} — key is always a {@code String}
 * (employeeId), value is any serialisable object.
 */
@Component
public class EmployeeEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EmployeeEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public EmployeeEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publishes an {@link EmployeeCreatedEvent} to the {@code employee.events} Kafka topic.
     *
     * @param event the event to publish
     */
    public void publishEmployeeCreated(EmployeeCreatedEvent event) {
        log.info("[PUBLISHER] Sending event: type={}, eventId={}, employeeId={}",
                event.eventType(), event.eventId(), event.employeeId());
        // key = employeeId — ensures all events for the same employee land on the same partition
        kafkaTemplate.send(KafkaConfig.TOPIC_NAME, event.employeeId(), event);
        log.info("[PUBLISHER] Event dispatched to topic '{}'", KafkaConfig.TOPIC_NAME);
    }
}

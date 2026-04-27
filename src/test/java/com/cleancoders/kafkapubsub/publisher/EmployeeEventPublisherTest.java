package com.cleancoders.kafkapubsub.publisher;

import com.cleancoders.kafkapubsub.config.KafkaConfig;
import com.cleancoders.kafkapubsub.dto.EmployeeCreatedEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Instant;

import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link EmployeeEventPublisher}.
 *
 * <p>Verifies that the publisher delegates correctly to {@link KafkaTemplate} using
 * the configured topic name and the employee ID as the message key.
 */
@ExtendWith(MockitoExtension.class)
class EmployeeEventPublisherTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @InjectMocks
    private EmployeeEventPublisher publisher;

    @Test
    void publishEmployeeCreated_sendsEventToTopic() {
        EmployeeCreatedEvent event = new EmployeeCreatedEvent(
                "evt-001",
                "EMPLOYEE_CREATED",
                Instant.parse("2026-04-26T10:00:00Z"),
                "emp-001",
                "Alice Smith",
                "alice@example.com",
                "Engineering"
        );

        publisher.publishEmployeeCreated(event);

        // Must send to the correct topic with the employee ID as the message key
        verify(kafkaTemplate).send(KafkaConfig.TOPIC_NAME, event.employeeId(), event);
    }

    @Test
    void publishEmployeeCreated_propagatesDistinctEventsIndependently() {
        EmployeeCreatedEvent first  = new EmployeeCreatedEvent("evt-A", "EMPLOYEE_CREATED", Instant.now(), "emp-A", "Bob",   "bob@example.com",   "HR");
        EmployeeCreatedEvent second = new EmployeeCreatedEvent("evt-B", "EMPLOYEE_CREATED", Instant.now(), "emp-B", "Carol", "carol@example.com", "Finance");

        publisher.publishEmployeeCreated(first);
        publisher.publishEmployeeCreated(second);

        verify(kafkaTemplate).send(KafkaConfig.TOPIC_NAME, first.employeeId(),  first);
        verify(kafkaTemplate).send(KafkaConfig.TOPIC_NAME, second.employeeId(), second);
    }
}

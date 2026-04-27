package com.cleancoders.kafkapubsub.consumer;

import com.cleancoders.kafkapubsub.config.KafkaConfig;
import com.cleancoders.kafkapubsub.dto.EmployeeCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Notification Consumer (Subscriber).
 *
 * <p>Listens on the {@code employee.events} topic as the {@code notification-group}
 * consumer group. Because it uses a dedicated group ID, it receives every event
 * independently of any other consumer group.
 *
 * <p>Responsibility: simulate sending a welcome e-mail to the new employee.
 * In production this would delegate to an email service (e.g., SendGrid, SES).
 */
@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @KafkaListener(topics = KafkaConfig.TOPIC_NAME, groupId = KafkaConfig.NOTIFICATION_GROUP)
    public void handleEmployeeCreated(EmployeeCreatedEvent event) {
        log.info("[NOTIFICATION] Employee created — sending welcome e-mail. " +
                 "name='{}', email='{}', department='{}'",
                event.name(), event.email(), event.department());

        // TODO: delegate to e-mail service (e.g., JavaMailSender / SendGrid SDK)
        sendWelcomeEmail(event);

        log.info("[NOTIFICATION] Welcome e-mail dispatched for employeeId='{}'", event.employeeId());
    }

    private void sendWelcomeEmail(EmployeeCreatedEvent event) {
        // Simulated — replace with real e-mail logic
        log.debug("[NOTIFICATION] (stub) welcome email sent to {}", event.email());
    }
}

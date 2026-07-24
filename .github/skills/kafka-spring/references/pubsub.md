# Kafka Publisher & Consumer Patterns

## Publisher

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class EmployeeEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishEmployeeCreated(EmployeeCreatedEvent event) {
        log.info("[PUBLISHER] type={}, eventId={}, employeeId={}",
            event.eventType(), event.eventId(), event.employeeId());
        // employeeId as message key — ensures ordering per employee
        kafkaTemplate.send(KafkaConfig.TOPIC_NAME, event.employeeId(), event);
    }
}
```

## Consumer

```java
@Component
@Slf4j
public class AuditConsumer {

    @KafkaListener(topics = KafkaConfig.TOPIC_NAME, groupId = KafkaConfig.AUDIT_GROUP)
    public void handleEmployeeCreated(EmployeeCreatedEvent event) {
        log.info("[AUDIT] type='{}', eventId='{}', employeeId='{}'",
            event.eventType(), event.eventId(), event.employeeId());
        // business logic here
    }
}
```

## Rules

- Use the domain entity's ID as the Kafka message key for partition ordering.
- Each consumer class gets its own `groupId` from `KafkaConfig` constants.
- Reference topic/group names via `KafkaConfig` constants — never inline strings.
- Log at the start of every listener method for observability.

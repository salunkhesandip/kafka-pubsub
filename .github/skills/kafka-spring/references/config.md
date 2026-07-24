# Kafka Topic & Serialization Config

## Location
`com.cleancoders.kafkapubsub.config.KafkaConfig`

## Config Template

```java
@Configuration
public class KafkaConfig {

    public static final String TOPIC_NAME          = "employee.events";
    public static final String NOTIFICATION_GROUP  = "notification-group";
    public static final String AUDIT_GROUP         = "audit-group";

    @Bean
    public NewTopic employeeEventsTopic() {
        return TopicBuilder.name(TOPIC_NAME)
            .partitions(3)
            .replicas(1)
            .build();
    }
}
```

## application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
    consumer:
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.cleancoders.kafkapubsub.dto"
```

## Rules

- Always use `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` pattern for env-override.
- New topics must be declared as `@Bean NewTopic` — Spring will create them at startup.
- Add every new DTO package to `spring.json.trusted.packages` or deserialization will fail.
- Use constants from `KafkaConfig` for topic names and group IDs.

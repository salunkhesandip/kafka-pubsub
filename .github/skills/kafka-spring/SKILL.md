---
name: kafka-spring
description: "Apache Kafka + Spring Boot pub/sub skill. Use when defining Kafka topics, writing KafkaTemplate publishers, writing @KafkaListener consumers, defining event record DTOs, or testing with embedded Kafka in this project."
argument-hint: "Describe the task (e.g., 'add Kafka topic', 'publish new event', 'add consumer group', 'write Kafka test')"
---

# Kafka Spring Boot Pub/Sub

## When to Use
- Adding or modifying Kafka topic beans in `KafkaConfig`
- Writing a publisher using `KafkaTemplate<String, Object>`
- Adding a new `@KafkaListener` consumer with a distinct `groupId`
- Defining a new immutable event record DTO
- Writing tests — use embedded Kafka, not Docker

## Procedure

1. Define the event as a Java `record`
2. Add a `NewTopic` bean to `KafkaConfig` if the topic is new
3. Implement publisher then consumer; use constants for topic/group names
4. Ensure `spring.json.trusted.packages` covers the new DTO package in `application.yml`
5. Write test using `@EmbeddedKafka` — no Docker required for tests

## References

| Domain | Reference |
|--------|-----------|
| Topic and serialization config | [config.md](./references/config.md) |
| Publisher & consumer patterns | [pubsub.md](./references/pubsub.md) |
| Event DTO conventions | [events.md](./references/events.md) |
| Testing with embedded Kafka | [testing.md](./references/testing.md) |

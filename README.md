# Kafka Pub/Sub — Spring Boot

A Spring Boot application demonstrating the **Pub/Sub pattern** with Apache Kafka. A single REST endpoint publishes `EmployeeCreatedEvent` messages to a Kafka topic, and two independent **consumer groups** — Notification and Audit — each receive every message simultaneously.

---

## Architecture

```
POST /api/employees
        │
        ▼
 EmployeeController
        │  publishes EmployeeCreatedEvent
        ▼
 EmployeeEventPublisher
        │  key = employeeId
        ▼
 employee.events  (Kafka Topic — 3 partitions)
        │
   ┌────┴────┐
   ▼         ▼
notification- audit-
group        group
   │              │
   ▼              ▼
Notification   Audit
Consumer       Consumer
(welcome email) (audit log)
```

Each consumer group maintains its own independent offset, so both groups receive every message regardless of each other's progress.

---

## RabbitMQ vs Kafka — Pub/Sub Comparison

| Concept           | RabbitMQ                   | Kafka                              |
|-------------------|----------------------------|------------------------------------|
| Broadcast mechanism | Fanout Exchange          | Topic + consumer groups            |
| Consumer isolation  | Separate queues          | Separate `groupId` per consumer    |
| Message routing   | Exchange → Queue bindings  | Producer writes to topic directly  |
| Ordering guarantee | Per-queue                | Per-partition (keyed by employeeId)|
| Message retention | Deleted after ACK          | Retained for configured period     |

---

## Tech Stack

| Layer           | Technology                        |
|-----------------|-----------------------------------|
| Framework       | Spring Boot 4.0.5                 |
| Messaging       | Spring Kafka / Apache Kafka       |
| API Docs        | SpringDoc OpenAPI 3.0 (Swagger UI)|
| Build           | Gradle (Groovy DSL)               |
| Java            | Java 25                           |
| Testing         | JUnit 5, Spring MVC Test, Embedded Kafka |
| Coverage        | JaCoCo                            |

---

## Prerequisites

- Java 25+
- Gradle 8+
- Apache Kafka (or Docker)

### Start Kafka with Docker

```bash
docker run -d --name kafka \
  -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

Or use **Docker Compose** with Kafka UI:

```yaml
services:
  kafka:
    image: bitnami/kafka:latest
    ports:
      - "9092:9092"
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

---

## Configuration

All Kafka connection details can be overridden through environment variables.

| Environment Variable       | Default          | Description                   |
|----------------------------|------------------|-------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS`  | `localhost:9092` | Kafka broker address          |

The server runs on port **8085**.

### Kafka Topic

| Property       | Value              |
|----------------|--------------------|
| Topic name     | `employee.events`  |
| Partitions     | 3                  |
| Replicas       | 1 (development)    |

The topic is auto-created on startup via the `NewTopic` bean in `KafkaConfig`.

### Consumer Groups

| Group ID             | Consumer              |
|----------------------|-----------------------|
| `notification-group` | `NotificationConsumer`|
| `audit-group`        | `AuditConsumer`       |

---

## Running the Application

```bash
./gradlew bootRun
```

Or with a custom Kafka broker:

```bash
KAFKA_BOOTSTRAP_SERVERS=my-broker:9092 ./gradlew bootRun
```

---

## API

### Create Employee

```
POST http://localhost:8085/api/employees
Content-Type: application/json
```

**Request body:**

```json
{
  "id": "EMP-001",
  "name": "Alice Smith",
  "email": "alice@example.com",
  "department": "Engineering"
}
```

**Response:** `201 Created`

```json
{
  "id": "EMP-001",
  "name": "Alice Smith",
  "email": "alice@example.com",
  "department": "Engineering"
}
```

Publishing triggers an `EmployeeCreatedEvent` broadcast to both consumer groups.

### Swagger UI

```
http://localhost:8085/swagger-ui.html
```

---

## Project Structure

```
src/
└── main/java/com/cleancoders/kafkapubsub/
    ├── KafkaPubsubApplication.java          # Entry point
    ├── config/
    │   └── KafkaConfig.java                 # Topic bean, group ID constants
    ├── controller/
    │   └── EmployeeController.java          # POST /api/employees
    ├── publisher/
    │   └── EmployeeEventPublisher.java      # Sends to Kafka topic (keyed by employeeId)
    ├── consumer/
    │   ├── NotificationConsumer.java        # notification-group listener
    │   └── AuditConsumer.java               # audit-group listener
    └── dto/
        ├── Employee.java                    # Request/response record
        └── EmployeeCreatedEvent.java        # Event payload record
```

---

## Testing

```bash
# Run all tests
./gradlew test

# Run tests with coverage report
./gradlew test jacocoTestReport
```

Coverage report is generated at `build/reports/jacoco/test/html/index.html`.

Tests use **Embedded Kafka** (`@EmbeddedKafka`) for the context load test and Mockito mocks for unit/slice tests — no running Kafka broker is required.

| Test class                    | Strategy                              |
|-------------------------------|---------------------------------------|
| `KafkaPubsubApplicationTests` | `@EmbeddedKafka` context load         |
| `EmployeeControllerTest`      | `@WebMvcTest` + mocked publisher      |
| `EmployeeEventPublisherTest`  | Mockito unit test, verifies `KafkaTemplate.send()` |
| `NotificationConsumerTest`    | Mockito `@Spy`, no exceptions expected|
| `AuditConsumerTest`           | Mockito `@Spy`, no exceptions expected|

---

## License

This project is provided as a learning sample and carries no specific license.

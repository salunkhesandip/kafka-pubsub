# AGENTS

## Scope

Instructions for AI coding agents working in this repository.

## Stack

- Java 25
- Spring Boot
- Apache Kafka
- Gradle Wrapper

## Fast Start

- Start app: `./gradlew.bat bootRun`
- Run tests + coverage: `./gradlew.bat test jacocoTestReport`

## Local Prerequisites

- Local Kafka cluster for runtime testing (see Docker Compose in README).
- For app runtime, set `KAFKA_BOOTSTRAP_SERVERS` when not using default localhost.

## Testing Notes

- Tests use embedded Kafka; Docker Kafka is typically not required for unit/integration test runs.

## References

- [README.md](README.md)
- [build.gradle](build.gradle)
- [src](src)

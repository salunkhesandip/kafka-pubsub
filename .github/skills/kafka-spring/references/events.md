# Event DTO Conventions

## Location
`com.cleancoders.kafkapubsub.dto`

## Event Record Template

```java
public record EmployeeCreatedEvent(
    String   eventId,
    String   eventType,
    Instant  occurredAt,
    String   employeeId,
    String   name,
    String   email,
    String   department
) {
    public static EmployeeCreatedEvent of(String employeeId, String name,
                                          String email, String department) {
        return new EmployeeCreatedEvent(
            UUID.randomUUID().toString(),
            "EMPLOYEE_CREATED",
            Instant.now(),
            employeeId,
            name, email, department
        );
    }
}
```

## Rules

- Events are **immutable records** — no setters, no JPA annotations.
- Always include `eventId` (UUID), `eventType` (string constant), and `occurredAt` (Instant).
- Use a static factory `of(...)` to populate generated metadata consistently.
- The record package must be listed in `spring.json.trusted.packages` in `application.yml`.

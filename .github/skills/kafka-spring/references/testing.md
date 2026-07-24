# Testing with Embedded Kafka

## Dependencies (already in build.gradle)

```groovy
testImplementation 'org.springframework.kafka:spring-kafka-test'
```

## Controller Test with ArgumentCaptor

```java
@WebMvcTest(EmployeeController.class)
class EmployeeControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private EmployeeEventPublisher publisher;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createEmployee_returns201_andPublishesEvent() throws Exception {
        var request = new CreateEmployeeRequest("Alice", "alice@x.com", "Eng", 70_000.0);

        mockMvc.perform(post("/api/employees")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isCreated());

        ArgumentCaptor<EmployeeCreatedEvent> captor =
            ArgumentCaptor.forClass(EmployeeCreatedEvent.class);
        verify(publisher).publishEmployeeCreated(captor.capture());
        assertThat(captor.getValue().name()).isEqualTo("Alice");
    }
}
```

## Integration Test with Embedded Kafka

```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = { KafkaConfig.TOPIC_NAME })
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class KafkaIntegrationTest {

    @Autowired
    private EmployeeEventPublisher publisher;

    @Test
    void publishedEvent_isConsumed() throws Exception {
        var event = EmployeeCreatedEvent.of("E1", "Alice", "a@x.com", "Eng");
        publisher.publishEmployeeCreated(event);
        // Use CountDownLatch or Awaitility to wait for consumer
    }
}
```

## Rules

- Use `@WebMvcTest` + `@MockitoBean EmployeeEventPublisher` for controller-layer tests — no Kafka needed.
- Use `@EmbeddedKafka` only for integration tests that must exercise the full publish/consume path.
- Do not start Docker Kafka for unit or integration tests — embedded Kafka is sufficient.
- Always override `spring.kafka.bootstrap-servers` with `${spring.embedded.kafka.brokers}` in test properties.

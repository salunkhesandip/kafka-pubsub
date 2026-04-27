package com.cleancoders.kafkapubsub.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka topology declaration.
 *
 * <p>Pattern: Pub/Sub via consumer groups — each consumer group independently
 * receives every message published to the topic. The publisher has no knowledge
 * of its consumers.
 *
 * <pre>
 *                    ┌────────────────────────────┐
 *  Publisher ──►  [employee.events]  ──►  notification-group ──► NotificationConsumer
 *                    │               ──►  audit-group        ──► AuditConsumer
 *                    └────────────────────────────┘
 * </pre>
 */
@Configuration
public class KafkaConfig {

    // ── Topic ─────────────────────────────────────────────────────────────────
    public static final String TOPIC_NAME = "employee.events";

    // ── Consumer groups ───────────────────────────────────────────────────────
    public static final String NOTIFICATION_GROUP = "notification-group";
    public static final String AUDIT_GROUP        = "audit-group";

    /**
     * Auto-creates the topic on startup if it does not already exist.
     *
     * <p>3 partitions — allows up to 3 parallel consumers per group.
     * 1 replica — suitable for local / single-broker development.
     */
    @Bean
    public NewTopic employeeEventsTopic() {
        return TopicBuilder.name(TOPIC_NAME)
                .partitions(3)
                .replicas(1)
                .build();
    }

    /**
     * Explicit producer factory typed {@code <String, Object>}.
     *
     * <p>Defining this bean prevents Spring Boot's auto-configured
     * {@code ProducerFactory<Object, Object>} from being created
     * (its {@code @ConditionalOnMissingBean(ProducerFactory.class)} fires).
     * Serializer configuration mirrors {@code application.yml}.
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * Explicit {@link KafkaTemplate} bean suppresses the auto-configured
     * wildcard-typed {@code KafkaTemplate<?, ?>}, which Spring cannot
     * resolve as an autowire candidate for {@code KafkaTemplate<String, Object>}.
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}

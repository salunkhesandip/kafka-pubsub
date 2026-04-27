package com.cleancoders.kafkapubsub;

import com.cleancoders.kafkapubsub.config.KafkaConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

// bootstrapServersProperty tells @EmbeddedKafka to automatically set the
// spring.kafka.bootstrap-servers property to the embedded broker's address.
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = { KafkaConfig.TOPIC_NAME },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@DirtiesContext
class KafkaPubsubApplicationTests {

	@Test
	void contextLoads() {
	}
}

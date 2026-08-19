package com.boottechsolutions.labsapi.config;

import com.boottechsolutions.labsapi.model.LabEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, LabEvent> producerFactory(KafkaProperties properties) {
        // buildProducerProperties() carries over everything from application.yml —
        // bootstrap-servers, security.protocol, sasl.*, ssl.* — so the SASL_SSL
        // wiring in application.yml applies here without repeating it in code.
        Map<String, Object> props = new HashMap<>(properties.buildProducerProperties(null));

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Durability: require acknowledgement from leader + all in-sync replicas.
        // Combined with idempotence, this is the safest producer configuration.
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Idempotence prevents duplicate messages when the producer retries after a
        // network timeout. The broker tracks a (ProducerID, sequence) pair per partition
        // and silently discards re-sent duplicates.
        // Requires: acks=all, max.in.flight.requests.per.connection <= 5
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Batching: accumulate records for up to 5ms before sending.
        // Reduces network round-trips at the cost of a small latency increase.
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);

        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);

        // Prevent type headers — consumers use VALUE_DEFAULT_TYPE instead
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, LabEvent> kafkaTemplate(ProducerFactory<String, LabEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}

package com.boottechsolutions.labssocket.config;

import com.boottechsolutions.labssocket.model.LabEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, LabEvent> consumerFactory(KafkaProperties properties) {
        // buildConsumerProperties() carries over bootstrap-servers, security.protocol,
        // sasl.* and ssl.* from application.yml — the SASL_SSL login only needs to be
        // declared once, in config, not duplicated here.
        Map<String, Object> props = new HashMap<>(properties.buildConsumerProperties(null));

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        // Manual commit — consumer calls ack.acknowledge() after successful processing.
        // Prevents message loss: if the app crashes between poll() and processing,
        // the uncommitted offset is re-delivered to the next consumer in the group.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Tune poll batch size: 50 records per poll loop iteration.
        // Increase for high-throughput batch consumers; keep low for latency-sensitive ones.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        // Trust the producer's package for deserialization; use the class name as the target type.
        // USE_TYPE_INFO_HEADERS=false means we ignore the __TypeId__ header and always
        // deserialize into LabEvent — required because labs-api sets ADD_TYPE_INFO_HEADERS=false.
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.boottechsolutions.*");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, LabEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(LabEvent.class, false)
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, LabEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, LabEvent> consumerFactory,
            KafkaTemplate<Object, Object> kafkaTemplate) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, LabEvent>();
        factory.setConsumerFactory(consumerFactory);

        // Concurrency = number of consumer threads.
        // Each thread manages its own KafkaConsumer instance.
        // The topic must have >= 3 partitions for all threads to be utilized.
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        // Dead-letter recovery: after all retries, publish the failed record to <topic>.DLT
        // and commit the original offset so the consumer does not stall. This producer
        // authenticates as labs-socket too, which needs its own Write ACL on the DLT
        // topic — see scripts/bootstrap.sh. Without it, DLT publishing fails with
        // TopicAuthorizationException and the error handler logs a swallowed failure.
        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);

        // FixedBackOff(intervalMs, maxAttempts):
        // 3 retries × 1 000 ms = up to 3s of retry before sending to DLT.
        // Use ExponentialBackOff for production to reduce pressure during broker degradation.
        var errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000L, 3L));

        // Skip retrying for programming errors — they will never self-resolve.
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }
}

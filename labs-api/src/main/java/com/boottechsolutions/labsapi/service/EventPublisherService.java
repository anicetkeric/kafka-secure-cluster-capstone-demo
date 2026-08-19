package com.boottechsolutions.labsapi.service;

import com.boottechsolutions.labsapi.dto.EventRequest;
import com.boottechsolutions.labsapi.model.LabEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class EventPublisherService {

    private final KafkaTemplate<String, LabEvent> kafkaTemplate;

    @Value("${kafka.topic.labs-events}")
    private String topic;

    public String publish(EventRequest request) {
        String eventId = UUID.randomUUID().toString();

        LabEvent event = new LabEvent(
                eventId,
                request.type(),
                request.payload(),
                Instant.now(),
                request.source() != null ? request.source() : "labs-api"
        );

        CompletableFuture<SendResult<String, LabEvent>> future =
                kafkaTemplate.send(topic, eventId, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                // A SaslAuthenticationException or AuthorizationException surfaces here,
                // not at startup — the producer only talks to the broker when send() is
                // first called, so a bad password or missing ACL fails silently until
                // the first real request comes in. Watch this log line in staging.
                log.error("Failed to publish event: eventId={}, error={}", eventId, ex.getMessage());
            } else {
                log.info("Published: eventId={}, topic={}, partition={}, offset={}",
                        eventId,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return eventId;
    }
}

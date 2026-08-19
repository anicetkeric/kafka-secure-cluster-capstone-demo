package com.boottechsolutions.labssocket.consumer;

import com.boottechsolutions.labssocket.model.LabEvent;
import com.boottechsolutions.labssocket.service.WebSocketBroadcastService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class EventConsumer {

    private final WebSocketBroadcastService broadcastService;

    @KafkaListener(
            topics = "${kafka.topic.labs-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, LabEvent> record, Acknowledgment ack) {
        log.info("Received: key={}, partition={}, offset={}, type={}",
                record.key(), record.partition(), record.offset(),
                record.value() != null ? record.value().type() : "null");

        // If broadcast() throws, the exception propagates to DefaultErrorHandler,
        // which retries (FixedBackOff) and then publishes to the DLT.
        // ack.acknowledge() is intentionally only called on the success path.
        broadcastService.broadcast(record.value());
        ack.acknowledge();
    }
}

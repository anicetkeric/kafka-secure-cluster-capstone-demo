package com.boottechsolutions.labssocket.service;

import com.boottechsolutions.labssocket.model.LabEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class WebSocketBroadcastService {

    private static final String EVENT_TOPIC = "/topic/events";

    private final SimpMessagingTemplate messagingTemplate;

    public void broadcast(LabEvent event) {
        log.debug("Broadcasting event: id={}, type={}", event.eventId(), event.type());
        messagingTemplate.convertAndSend(EVENT_TOPIC, event);
    }
}

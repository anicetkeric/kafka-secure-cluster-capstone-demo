package com.boottechsolutions.labsapi.controller;

import com.boottechsolutions.labsapi.dto.EventRequest;
import com.boottechsolutions.labsapi.dto.EventResponse;
import com.boottechsolutions.labsapi.service.EventPublisherService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/events")
@RequiredArgsConstructor
public class EventController {

    private final EventPublisherService publisherService;

    @PostMapping
    public ResponseEntity<EventResponse> publish(@Valid @RequestBody EventRequest request) {
        String eventId = publisherService.publish(request);
        return ResponseEntity.accepted()
                .body(new EventResponse(eventId, "ACCEPTED", "Event queued for processing"));
    }
}

package com.boottechsolutions.labsapi.model;

import java.time.Instant;

public record LabEvent(
        String eventId,
        EventType type,
        String payload,
        Instant timestamp,
        String source
) {}

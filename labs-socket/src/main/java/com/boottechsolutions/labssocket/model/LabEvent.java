package com.boottechsolutions.labssocket.model;

import java.time.Instant;

// Mirrors labs-api's LabEvent. Using String for type avoids
// enum coupling across service boundaries — forward-compatible
// if labs-api adds new event types without redeploying labs-socket.
public record LabEvent(
        String eventId,
        String type,
        String payload,
        Instant timestamp,
        String source
) {}

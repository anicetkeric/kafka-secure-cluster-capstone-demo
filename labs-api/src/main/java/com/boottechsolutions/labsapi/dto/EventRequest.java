package com.boottechsolutions.labsapi.dto;

import com.boottechsolutions.labsapi.model.EventType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record EventRequest(
        @NotNull EventType type,
        @NotBlank String payload,
        String source
) {}

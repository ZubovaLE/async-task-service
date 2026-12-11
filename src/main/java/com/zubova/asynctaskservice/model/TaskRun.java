package com.zubova.asynctaskservice.model;

import java.time.Duration;
import java.util.UUID;

public record TaskRun(Long id, UUID eventId, UUID executionId, long duration, Duration queueWaitDuration) {
}
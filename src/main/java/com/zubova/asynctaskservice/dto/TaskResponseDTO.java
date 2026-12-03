package com.zubova.asynctaskservice.dto;

import com.zubova.asynctaskservice.model.TaskStatus;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.UUID;

public record TaskResponseDTO(
        Long id,
        UUID eventId,
        String name,
        @Schema(description = "Длительность в миллисекундах")
        long duration,
        TaskStatus status,
        int progress,
        String result,
        Instant createdAt,
        Instant startedAt,
        Instant finishedAt,
        @Schema(description = "Количество начатых попыток выполнения")
        int attempts,
        @Schema(description = "Максимальное количество попыток, включая первую")
        int maxAttempts,
        @Schema(description = "Срок действия права текущего воркера на выполнение задачи")
        Instant leaseUntil,
        @Schema(description = "Время, начиная с которого разрешена следующая попытка")
        Instant nextRetryAt
) {
}
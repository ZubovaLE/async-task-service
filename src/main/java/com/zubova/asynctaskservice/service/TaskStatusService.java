package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class TaskStatusService {

    private static final int PROGRESS_UPDATE_STEP = 25;
    private final TaskUpdateService taskUpdateService;
    private final long heartbeatIntervalMs;

    public TaskStatusService(TaskUpdateService taskUpdateService,
                             @Value("${task.processing.heartbeat-interval-ms:5000}") long heartbeatIntervalMs,
                             @Value("${task.processing.lease-duration-ms:30000}") long leaseDurationMs) {
        if (heartbeatIntervalMs <= 0 || heartbeatIntervalMs >= leaseDurationMs) {
            throw new IllegalArgumentException("Интервал heartbeat должен быть положительным и меньше срока владения");
        }
        this.taskUpdateService = taskUpdateService;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public void executeTask(TaskRun run) {
        long elapsed = 0;
        int lastSavedProgress = 0;

        long heartbeatIntervalNanos = TimeUnit.MILLISECONDS.toNanos(heartbeatIntervalMs);
        long lastHeartbeat = System.nanoTime();

        try {
            while (elapsed < run.duration()) {
                long step = Math.min(1000L, Math.min(heartbeatIntervalMs, run.duration() - elapsed));
                Thread.sleep(step);
                elapsed += step;

                if (elapsed == run.duration()) {
                    break;
                }

                long now = System.nanoTime();

                if (now - lastHeartbeat >= heartbeatIntervalNanos) {
                    if (!taskUpdateService.updateLeaseUntil(run.id(), run.executionId())) {
                        log.warn("Не удалось продлить владение попыткой {} задачи {}", run.executionId(), run.id());
                        return;
                    }
                    lastHeartbeat = now;
                }

                int progress = Math.min(99, (int) ((double) elapsed / run.duration() * 100));

                if (progress - lastSavedProgress >= PROGRESS_UPDATE_STEP) {
                    if (!taskUpdateService.updateProgress(run.id(), run.executionId(), progress)) {
                        log.warn("Попытка {} задачи {} больше не активна", run.executionId(), run.id());
                        return;
                    }
                    lastSavedProgress = progress;
                }
            }

            if (!taskUpdateService.updateTaskStatus(
                    run.id(), run.executionId(), TaskStatus.COMPLETED, 100, "Задача выполнена успешно"
            )) {
                log.warn("Финальный результат попытки {} задачи {} отклонен", run.executionId(), run.id());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Выполнение задачи {} прервано", run.id());
        } catch (RuntimeException e) {
            log.error("Ошибка выполнения попытки {} задачи {}", run.executionId(), run.id(), e);
        }
    }

}
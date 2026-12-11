package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.metrics.TaskMetrics;
import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class TaskStatusService {

    private static final int PROGRESS_UPDATE_STEP = 25;
    private final TaskUpdateService taskUpdateService;
    private final TaskMetrics taskMetrics;
    private final long heartbeatIntervalMs;

    public TaskStatusService(TaskUpdateService taskUpdateService, TaskMetrics taskMetrics,
                             @Value("${task.processing.heartbeat-interval-ms:5000}") long heartbeatIntervalMs,
                             @Value("${task.processing.lease-duration-ms:30000}") long leaseDurationMs) {
        if (heartbeatIntervalMs <= 0 || heartbeatIntervalMs >= leaseDurationMs) {
            throw new IllegalArgumentException("Интервал heartbeat должен быть положительным и меньше срока владения");
        }
        this.taskUpdateService = taskUpdateService;
        this.taskMetrics = taskMetrics;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public void executeTask(TaskRun run) {
        long startedAt = System.nanoTime();
        try {
            putTaskContext(run);
            taskMetrics.recordQueueWaitDuration(run.queueWaitDuration());
            log.info("Начато выполнение задачи");

            if (processTask(run, startedAt)) {
                completeTask(run);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Выполнение задачи прервано");
        } catch (RuntimeException e) {
            log.error("Ошибка выполнения задачи", e);
        } finally {
            MDC.remove("eventId");
            MDC.remove("taskId");
            MDC.remove("executionId");

            taskMetrics.recordExecutionDuration(System.nanoTime() - startedAt);
        }
    }

    private void putTaskContext(TaskRun run) {
        MDC.put("eventId", run.eventId().toString());
        MDC.put("taskId", run.id().toString());
        MDC.put("executionId", run.executionId().toString());
    }

    private boolean processTask(TaskRun run, long startedAt) throws InterruptedException {
        long elapsed = 0;
        int lastSavedProgress = 0;

        long heartbeatIntervalNanos = TimeUnit.MILLISECONDS.toNanos(heartbeatIntervalMs);
        long lastHeartbeat = startedAt;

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
                    taskMetrics.recordConflict();
                    log.warn("Не удалось продлить владение задачей");
                    return false;
                }
                lastHeartbeat = now;
            }

            int progress = Math.min(99, (int) ((double) elapsed / run.duration() * 100));

            if (progress - lastSavedProgress >= PROGRESS_UPDATE_STEP) {
                if (!taskUpdateService.updateProgress(run.id(), run.executionId(), progress)) {
                    taskMetrics.recordConflict();
                    log.warn("Попытка выполнения больше не активна");
                    return false;
                }
                lastSavedProgress = progress;
            }
        }

        return true;
    }

    private void completeTask(TaskRun run) {
        boolean completed;
        try {
            completed = taskUpdateService.updateTaskStatus(
                    run.id(), run.executionId(), TaskStatus.COMPLETED, 100, "Задача выполнена успешно");
        } catch (RuntimeException e) {
            taskMetrics.recordResultError();
            throw e;
        }
        if (completed) {
            log.info("Задача успешно выполнена");
        } else {
            taskMetrics.recordConflict();
            log.warn("Финальный результат попытки отклонен");
        }
    }

}
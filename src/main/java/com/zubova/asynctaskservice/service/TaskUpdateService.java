package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TaskUpdateService {

    private final TaskRepository taskRepository;

    @Value("${task.processing.lease-duration-ms:30000}")
    private long leaseDurationMs;
    @Value("${task.processing.retry-delay-ms:10000}")
    private long retryDelayMs;

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public boolean updateProgress(Long id, UUID executionId, int progress) {
        if (progress < 0 || progress > 99) {
            throw new IllegalArgumentException("Промежуточный прогресс должен быть от 0 до 99");
        }
        return taskRepository.updateProgress(id, executionId, progress) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public boolean updateTaskStatus(Long id, UUID executionId, TaskStatus newStatus, int progress, String result) {
        if (newStatus != TaskStatus.COMPLETED && newStatus != TaskStatus.FAILED) {
            throw new IllegalArgumentException("Ожидался финальный статус задачи");
        }
        if (progress < 0 || progress > 100) {
            throw new IllegalArgumentException("Прогресс должен быть от 0 до 100");
        }

        int finalProgress = newStatus == TaskStatus.COMPLETED ? 100 : Math.min(progress, 99);
        return taskRepository.finishExecution(id, executionId, newStatus.name(), finalProgress, result) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public boolean updateLeaseUntil(Long id, UUID executionId) {
        return taskRepository.updateLeaseUntil(id, executionId, leaseDurationMs) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public boolean handleRetryableFailure(Long id, UUID executionId, String result) {
        return taskRepository.handleRetryableFailure(id, executionId, result, retryDelayMs) == 1;
    }

}
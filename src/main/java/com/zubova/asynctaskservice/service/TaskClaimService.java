package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TaskClaimService {

    private final TaskRepository taskRepository;

    @Value("${task.processing.lease-duration-ms:30000}")
    private long leaseDurationMs;

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public Optional<TaskRun> claimNextTask() {
        return taskRepository.findAndLockFirstNewTask()
                .map(task -> {
                    Instant now = taskRepository.currentTime();

                    task.setStatus(TaskStatus.IN_PROGRESS);
                    task.setExecutionId(UUID.randomUUID());
                    task.setStartedAt(now);
                    task.setFinishedAt(null);
                    task.setProgress(0);
                    task.setResult(null);
                    task.setAttempts(task.getAttempts() + 1);
                    task.setLeaseUntil(now.plusMillis(leaseDurationMs));
                    task.setNextRetryAt(null);
                    taskRepository.saveAndFlush(task);

                    return new TaskRun(task.getId(), task.getExecutionId(), task.getDuration());
                });
    }

}
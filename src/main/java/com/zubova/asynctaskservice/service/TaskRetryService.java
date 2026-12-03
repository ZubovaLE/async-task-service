package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.exception.TaskNotFoundException;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class TaskRetryService {

    private final TaskRepository taskRepository;

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public boolean retryFailedTask(Long id) {
        Task task = taskRepository.findByIdForUpdate(id).orElseThrow(() -> new TaskNotFoundException(id));

        if (task.getStatus() != TaskStatus.FAILED || task.getAttempts() >= task.getMaxAttempts()) {
            return false;
        }

        task.setStatus(TaskStatus.NEW);
        task.setExecutionId(null);
        task.setStartedAt(null);
        task.setFinishedAt(null);
        task.setProgress(0);
        task.setResult(null);
        task.setLeaseUntil(null);
        task.setNextRetryAt(null);

        return true;
    }

}
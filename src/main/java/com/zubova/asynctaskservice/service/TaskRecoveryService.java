package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class TaskRecoveryService {

    private final TaskRepository taskRepository;

    @Value("${task.processing.retry-delay-ms:10000}")
    private long retryDelayMs;

    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 5)
    public int recover() {
        return taskRepository.recoverExpiredTasks(retryDelayMs);
    }

}
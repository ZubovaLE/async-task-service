package com.zubova.asynctaskservice.scheduler;

import com.zubova.asynctaskservice.metrics.TaskMetrics;
import com.zubova.asynctaskservice.service.TaskRecoveryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class TaskRecoveryScheduler {

    private final TaskRecoveryService taskRecoveryService;
    private final TaskMetrics taskMetrics;

    @Scheduled(fixedDelayString = "${task.processing.recovery-interval-ms:5000}")
    public void recover() {
        int recoveredCount = taskRecoveryService.recover();

        if (recoveredCount > 0) {
            taskMetrics.recordRecoveredTasks(recoveredCount);
            log.info("Восстановлено просроченных задач: {}", recoveredCount);
        }
    }

}
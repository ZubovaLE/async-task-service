package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.metrics.TaskMetrics;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import com.zubova.asynctaskservice.scheduler.TaskRecoveryScheduler;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@DataJpaTest(properties = {
        "spring.datasource.hikari.connection-init-sql=SET lock_timeout = '5s'",
        "task.processing.retry-delay-ms=3600000",
        "task.processing.lease-duration-ms=30000"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@Import({TaskRecoveryService.class, TaskClaimService.class, TaskUpdateService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class TaskRecoveryServiceTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskRecoveryService taskRecoveryService;

    @Autowired
    private TaskClaimService taskClaimService;

    @Autowired
    private TaskUpdateService taskUpdateService;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void setUp() {
        taskRepository.deleteAllInBatch();
    }

    @Test
    void recover_whenLeaseIsExpiredAndAttemptsRemain_shouldScheduleRetry() {
        Task expiredTask = createRunningTask(1, Instant.EPOCH);
        Instant before = taskRepository.currentTime();

        taskRecoveryService.recover();

        Instant after = taskRepository.currentTime();
        Task recoveredTask = taskRepository.findById(expiredTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, recoveredTask.getStatus()),
                () -> assertEquals(1, recoveredTask.getAttempts()),
                () -> assertEquals(5, recoveredTask.getMaxAttempts()),
                () -> assertNull(recoveredTask.getExecutionId()),
                () -> assertNull(recoveredTask.getLeaseUntil()),
                () -> assertNull(recoveredTask.getStartedAt()),
                () -> assertNull(recoveredTask.getFinishedAt()),
                () -> assertEquals(0, recoveredTask.getProgress()),
                () -> assertEquals("Истекло время владения задачей", recoveredTask.getResult()),
                () -> assertNotNull(recoveredTask.getNextRetryAt()),
                () -> assertFalse(recoveredTask.getNextRetryAt().isBefore(before.plusSeconds(3600))),
                () -> assertFalse(recoveredTask.getNextRetryAt().isAfter(after.plusSeconds(3600)))
        );
        assertTrue(taskClaimService.claimNextTask().isEmpty());
    }

    @Test
    void recover_whenLeaseIsExpiredAndAttemptsAreExhausted_shouldFailTask() {
        Task expiredTask = createRunningTask(5, Instant.EPOCH);

        taskRecoveryService.recover();

        Task failedTask = taskRepository.findById(expiredTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.FAILED, failedTask.getStatus()),
                () -> assertEquals(5, failedTask.getAttempts()),
                () -> assertEquals(50, failedTask.getProgress()),
                () -> assertEquals(expiredTask.getStartedAt(), failedTask.getStartedAt()),
                () -> assertNotNull(failedTask.getFinishedAt()),
                () -> assertNull(failedTask.getExecutionId()),
                () -> assertNull(failedTask.getLeaseUntil()),
                () -> assertNull(failedTask.getNextRetryAt()),
                () -> assertEquals("Истекло время владения задачей", failedTask.getResult())
        );
    }

    @Test
    void recover_whenLeaseIsActive_shouldLeaveTaskUnchanged() {
        Task runningTask = createRunningTask(1, taskRepository.currentTime().plusSeconds(3600));

        taskRecoveryService.recover();

        Task unchangedTask = taskRepository.findById(runningTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, unchangedTask.getStatus()),
                () -> assertEquals(runningTask.getExecutionId(), unchangedTask.getExecutionId()),
                () -> assertEquals(runningTask.getLeaseUntil(), unchangedTask.getLeaseUntil()),
                () -> assertEquals(runningTask.getVersion(), unchangedTask.getVersion())
        );
    }

    @Test
    void recover_whenTaskIsCompleted_shouldLeaveTaskUnchanged() {
        Task completedTask = createRunningTask(1, taskRepository.currentTime().plusSeconds(3600));
        assertTrue(taskUpdateService.updateTaskStatus(
                completedTask.getId(), completedTask.getExecutionId(), TaskStatus.COMPLETED, 100, "Готово"
        ));
        Long version = taskRepository.findById(completedTask.getId()).orElseThrow().getVersion();

        taskRecoveryService.recover();

        Task unchangedTask = taskRepository.findById(completedTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.COMPLETED, unchangedTask.getStatus()),
                () -> assertEquals("Готово", unchangedTask.getResult()),
                () -> assertEquals(version, unchangedTask.getVersion())
        );
    }

    @Test
    void recover_whenExpiredTaskIsLocked_shouldSkipItAndRecoverOtherTask() {
        Task lockedTask = createRunningTask(1, Instant.EPOCH);
        Task availableTask = createRunningTask(1, Instant.EPOCH);
        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

        transactionTemplate.executeWithoutResult(status -> {
            taskRepository.findByIdForUpdate(lockedTask.getId()).orElseThrow();
            taskRecoveryService.recover();
        });

        Task unchangedTask = taskRepository.findById(lockedTask.getId()).orElseThrow();
        Task recoveredTask = taskRepository.findById(availableTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, unchangedTask.getStatus()),
                () -> assertEquals(lockedTask.getVersion(), unchangedTask.getVersion()),
                () -> assertEquals(TaskStatus.NEW, recoveredTask.getStatus())
        );
    }

    @Test
    void recover_whenTwoWorkersRecoverSameTask_shouldRecoverOnlyOnce() throws Exception {
        Task expiredTask = createRunningTask(1, Instant.EPOCH);
        CyclicBarrier barrier = new CyclicBarrier(2);
        Callable<Void> recover = () -> {
            barrier.await(5, TimeUnit.SECONDS);
            taskRecoveryService.recover();
            return null;
        };

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Void> first = executor.submit(recover);
            Future<Void> second = executor.submit(recover);
            first.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);
        }

        Task recoveredTask = taskRepository.findById(expiredTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, recoveredTask.getStatus()),
                () -> assertEquals(expiredTask.getVersion() + 1, recoveredTask.getVersion()),
                () -> assertEquals(1, recoveredTask.getAttempts())
        );
    }

    @Test
    void recover_whenTaskIsClaimedAgain_shouldRejectUpdatesFromOldExecution() {
        Task expiredTask = createRunningTask(1, Instant.EPOCH);
        taskRecoveryService.recover();
        Task recoveredTask = taskRepository.findById(expiredTask.getId()).orElseThrow();
        recoveredTask.setNextRetryAt(Instant.EPOCH);
        taskRepository.save(recoveredTask);

        TaskRun newRun = taskClaimService.claimNextTask().orElseThrow();

        assertEquals(expiredTask.getId(), newRun.id());
        assertNotEquals(expiredTask.getExecutionId(), newRun.executionId());
        assertFalse(taskUpdateService.updateLeaseUntil(newRun.id(), expiredTask.getExecutionId()));
        assertFalse(taskUpdateService.updateProgress(newRun.id(), expiredTask.getExecutionId(), 75));
        assertFalse(taskUpdateService.updateTaskStatus(
                newRun.id(), expiredTask.getExecutionId(), TaskStatus.COMPLETED, 100, "Старый результат"
        ));
        assertTrue(taskUpdateService.updateTaskStatus(
                newRun.id(), newRun.executionId(), TaskStatus.COMPLETED, 100, "Новый результат"
        ));

        Task completedTask = taskRepository.findById(newRun.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.COMPLETED, completedTask.getStatus()),
                () -> assertEquals(2, completedTask.getAttempts()),
                () -> assertEquals("Новый результат", completedTask.getResult())
        );
    }

    @Test
    void recover_whenSchedulerProcessesExpiredTasks_shouldCountEachTaskOnce() {
        createRunningTask(1, Instant.EPOCH);
        createRunningTask(5, Instant.EPOCH);
        createRunningTask(1, taskRepository.currentTime().plusSeconds(3600));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            TaskRecoveryScheduler scheduler = new TaskRecoveryScheduler(taskRecoveryService, new TaskMetrics(registry));

            scheduler.recover();
            assertEquals(2.0, registry.get("task.recovered").counter().count());

            scheduler.recover();
            assertEquals(2.0, registry.get("task.recovered").counter().count());
        } finally {
            registry.close();
        }
    }

    private Task createRunningTask(int attempts, Instant leaseUntil) {
        Task task = new Task();
        task.setEventId(UUID.randomUUID());
        task.setName("task");
        task.setDuration(1000L);
        task.setStatus(TaskStatus.IN_PROGRESS);
        task.setAttempts(attempts);
        task.setMaxAttempts(5);
        task.setExecutionId(UUID.randomUUID());
        task.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
        task.setLeaseUntil(leaseUntil);
        task.setProgress(50);

        return taskRepository.save(task);
    }

}
package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@DataJpaTest(properties = {
        "task.processing.lease-duration-ms=30000",
        "task.processing.retry-delay-ms=10000"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@Import({TaskClaimService.class, TaskUpdateService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class TaskUpdateServiceTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private TaskClaimService taskClaimService;

    @Autowired
    private TaskUpdateService taskUpdateService;

    @Autowired
    private TaskRepository taskRepository;

    @BeforeEach
    void setUp() {
        taskRepository.deleteAllInBatch();
    }

    @Test
    void updateProgress_whenExecutionIsActive_shouldUpdateProgress() {
        TaskRun run = createRunningTask();
        int progress = 25;

        assertTrue(taskUpdateService.updateProgress(run.id(), run.executionId(), progress));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(progress, savedTask.getProgress()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, savedTask.getStatus()),
                () -> assertEquals(run.executionId(), savedTask.getExecutionId()),
                () -> assertNull(savedTask.getFinishedAt())
        );
    }

    @Test
    void updateProgress_whenProgressDecreases_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        assertTrue(taskUpdateService.updateProgress(run.id(), run.executionId(), 50));
        assertFalse(taskUpdateService.updateProgress(run.id(), run.executionId(), 25));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertEquals(50, savedTask.getProgress());
    }

    @Test
    void updateTaskStatus_whenTaskCompletes_shouldSaveResult() {
        TaskRun run = createRunningTask();
        String result = "Задача выполнена успешно";

        assertTrue(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.COMPLETED, savedTask.getStatus()),
                () -> assertEquals(100, savedTask.getProgress()),
                () -> assertEquals(result, savedTask.getResult()),
                () -> assertNotNull(savedTask.getFinishedAt()),
                () -> assertNull(savedTask.getLeaseUntil()),
                () -> assertNull(savedTask.getNextRetryAt())
        );
    }

    @Test
    void updateTaskStatus_whenTaskFails_shouldSaveFailure() {
        TaskRun run = createRunningTask();
        String result = "Ошибка выполнения задачи";
        int progress = 50;

        assertTrue(taskUpdateService.updateTaskStatus(
                run.id(), run.executionId(), TaskStatus.FAILED, progress, result
        ));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.FAILED, savedTask.getStatus()),
                () -> assertEquals(progress, savedTask.getProgress()),
                () -> assertEquals(result, savedTask.getResult()),
                () -> assertNotNull(savedTask.getFinishedAt()),
                () -> assertNull(savedTask.getLeaseUntil()),
                () -> assertNull(savedTask.getNextRetryAt())
        );
    }

    @Test
    void updateProgress_whenExecutionIdDiffers_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        assertFalse(taskUpdateService.updateProgress(run.id(), UUID.randomUUID(), 50));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertEquals(0, savedTask.getProgress());
    }

    @Test
    void updateTaskStatus_whenExecutionIdDiffers_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        assertFalse(taskUpdateService.updateTaskStatus(
                run.id(), UUID.randomUUID(), TaskStatus.COMPLETED, 100, "Устаревший результат"
        ));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, savedTask.getStatus()),
                () -> assertEquals(run.executionId(), savedTask.getExecutionId()),
                () -> assertEquals(0, savedTask.getProgress()),
                () -> assertNull(savedTask.getResult()),
                () -> assertNull(savedTask.getFinishedAt())
        );
    }

    @Test
    void updateTaskStatus_whenTaskIsAlreadyCompleted_shouldRejectUpdate() {
        TaskRun run = createRunningTask();
        String result = "Задача выполнена успешно";

        assertTrue(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result));
        assertFalse(taskUpdateService.updateTaskStatus(
                run.id(), run.executionId(), TaskStatus.FAILED, 50, "Ошибка выполнения"
        ));
        assertFalse(taskUpdateService.updateProgress(run.id(), run.executionId(), 50));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.COMPLETED, savedTask.getStatus()),
                () -> assertEquals(100, savedTask.getProgress()),
                () -> assertEquals(result, savedTask.getResult())
        );
    }

    @Test
    void updateLeaseUntil_whenExecutionIsActive_shouldExtendLeaseFromCurrentTime() {
        TaskRun run = createRunningTask();
        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(taskRepository.currentTime().plusSeconds(15));
        task.setProgress(25);
        taskRepository.save(task);

        Instant previousLease = taskRepository.findById(run.id()).orElseThrow().getLeaseUntil();
        Instant before = taskRepository.currentTime();
        assertTrue(taskUpdateService.updateLeaseUntil(run.id(), run.executionId()));
        Instant after = taskRepository.currentTime();

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertNotNull(savedTask.getLeaseUntil()),
                () -> assertTrue(savedTask.getLeaseUntil().isAfter(previousLease)),
                () -> assertFalse(savedTask.getLeaseUntil().isBefore(before.plusSeconds(30))),
                () -> assertFalse(savedTask.getLeaseUntil().isAfter(after.plusSeconds(30))),
                () -> assertEquals(TaskStatus.IN_PROGRESS, savedTask.getStatus()),
                () -> assertEquals(run.executionId(), savedTask.getExecutionId()),
                () -> assertEquals(25, savedTask.getProgress()),
                () -> assertEquals(1, savedTask.getAttempts())
        );
    }

    @Test
    void updateLeaseUntil_whenExecutionIdDiffers_shouldRejectUpdate() {
        TaskRun run = createRunningTask();
        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(taskRepository.currentTime().plusSeconds(3600));
        taskRepository.save(task);
        Instant leaseUntil = taskRepository.findById(run.id()).orElseThrow().getLeaseUntil();

        assertFalse(taskUpdateService.updateLeaseUntil(run.id(), UUID.randomUUID()));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertEquals(leaseUntil, savedTask.getLeaseUntil());
    }

    @Test
    void updateLeaseUntil_whenLeaseIsExpired_shouldRejectUpdate() {
        TaskRun run = createRunningTask();
        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(Instant.EPOCH);
        taskRepository.save(task);

        assertFalse(taskUpdateService.updateLeaseUntil(run.id(), run.executionId()));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertEquals(Instant.EPOCH, savedTask.getLeaseUntil());
    }

    @Test
    void updateProgress_whenLeaseIsExpired_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(Instant.EPOCH);
        taskRepository.save(task);

        assertFalse(taskUpdateService.updateProgress(run.id(), run.executionId(), 50));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(0, savedTask.getProgress()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, savedTask.getStatus()),
                () -> assertEquals(run.executionId(), savedTask.getExecutionId())
        );
    }

    @Test
    void updateTaskStatus_whenLeaseIsExpired_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(Instant.EPOCH);
        taskRepository.save(task);

        assertFalse(taskUpdateService.updateTaskStatus(
                run.id(), run.executionId(), TaskStatus.COMPLETED, 100, "Устаревший результат"
        ));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, savedTask.getStatus()),
                () -> assertEquals(0, savedTask.getProgress()),
                () -> assertNull(savedTask.getResult()),
                () -> assertNull(savedTask.getFinishedAt()),
                () -> assertEquals(Instant.EPOCH, savedTask.getLeaseUntil())
        );
    }

    @Test
    void updateTaskStatus_whenFailureProgressIsLower_shouldPreserveSavedProgress() {
        TaskRun run = createRunningTask();

        assertTrue(taskUpdateService.updateProgress(run.id(), run.executionId(), 75));

        assertTrue(taskUpdateService.updateTaskStatus(
                run.id(), run.executionId(), TaskStatus.FAILED, 50, "Ошибка выполнения задачи"
        ));

        Task savedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.FAILED, savedTask.getStatus()),
                () -> assertEquals(75, savedTask.getProgress())
        );
    }

    @Test
    void handleRetryableFailure_whenAttemptsRemain_shouldScheduleRetry() {
        TaskRun run = createRunningTask();
        String result = "Временная ошибка";

        assertTrue(taskUpdateService.updateProgress(run.id(), run.executionId(), 50));
        Instant before = taskRepository.currentTime();

        assertTrue(taskUpdateService.handleRetryableFailure(run.id(), run.executionId(), result));

        Instant after = taskRepository.currentTime();
        Task retriedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, retriedTask.getStatus()),
                () -> assertEquals(1, retriedTask.getAttempts()),
                () -> assertEquals(0, retriedTask.getProgress()),
                () -> assertEquals(result, retriedTask.getResult()),
                () -> assertNull(retriedTask.getExecutionId()),
                () -> assertNull(retriedTask.getLeaseUntil()),
                () -> assertNull(retriedTask.getStartedAt()),
                () -> assertNull(retriedTask.getFinishedAt()),
                () -> assertNotNull(retriedTask.getNextRetryAt()),
                () -> assertFalse(retriedTask.getNextRetryAt().isBefore(before.plusSeconds(10))),
                () -> assertFalse(retriedTask.getNextRetryAt().isAfter(after.plusSeconds(10)))
        );
    }

    @Test
    void handleRetryableFailure_whenAttemptsAreExhausted_shouldFailTask() {
        TaskRun run = createRunningTask();
        String result = "Временная ошибка";

        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setAttempts(task.getMaxAttempts());
        taskRepository.save(task);

        assertTrue(taskUpdateService.updateProgress(run.id(), run.executionId(), 50));
        assertTrue(taskUpdateService.handleRetryableFailure(run.id(), run.executionId(), result));

        Task failedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.FAILED, failedTask.getStatus()),
                () -> assertEquals(task.getMaxAttempts(), failedTask.getAttempts()),
                () -> assertEquals(50, failedTask.getProgress()),
                () -> assertEquals(result, failedTask.getResult()),
                () -> assertNotNull(failedTask.getFinishedAt()),
                () -> assertNull(failedTask.getLeaseUntil()),
                () -> assertNull(failedTask.getNextRetryAt())
        );
    }

    @Test
    void handleRetryableFailure_whenExecutionIdDiffers_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        assertFalse(taskUpdateService.handleRetryableFailure(
                run.id(), UUID.randomUUID(), "Временная ошибка"
        ));

        Task unchangedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, unchangedTask.getStatus()),
                () -> assertEquals(run.executionId(), unchangedTask.getExecutionId()),
                () -> assertNull(unchangedTask.getNextRetryAt())
        );
    }

    @Test
    void handleRetryableFailure_whenLeaseIsExpired_shouldRejectUpdate() {
        TaskRun run = createRunningTask();

        Task task = taskRepository.findById(run.id()).orElseThrow();
        task.setLeaseUntil(Instant.EPOCH);
        taskRepository.save(task);

        assertFalse(taskUpdateService.handleRetryableFailure(
                run.id(), run.executionId(), "Временная ошибка"
        ));

        Task unchangedTask = taskRepository.findById(run.id()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, unchangedTask.getStatus()),
                () -> assertEquals(Instant.EPOCH, unchangedTask.getLeaseUntil()),
                () -> assertNull(unchangedTask.getNextRetryAt())
        );
    }

    private TaskRun createRunningTask() {
        Task task = new Task();
        task.setEventId(UUID.randomUUID());
        task.setName("task");
        task.setDuration(1000L);
        task.setMaxAttempts(5);
        taskRepository.save(task);

        return taskClaimService.claimNextTask().orElseThrow();
    }

}
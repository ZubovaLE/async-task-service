package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.exception.TaskNotFoundException;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@DataJpaTest(properties = "spring.datasource.hikari.connection-init-sql=SET lock_timeout = '5s'")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@Import(TaskRetryService.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class TaskRetryServiceTest {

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
    private TaskRetryService taskRetryService;

    @BeforeEach
    void setUp() {
        taskRepository.deleteAllInBatch();
    }

    @Test
    void retryFailedTask_whenAttemptsRemain_shouldResetTaskWithoutChangingBudget() {
        Task failedTask = createTask(TaskStatus.FAILED, 2);

        assertTrue(taskRetryService.retryFailedTask(failedTask.getId()));

        Task retriedTask = taskRepository.findById(failedTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, retriedTask.getStatus()),
                () -> assertEquals(2, retriedTask.getAttempts()),
                () -> assertEquals(5, retriedTask.getMaxAttempts()),
                () -> assertEquals(0, retriedTask.getProgress()),
                () -> assertNull(retriedTask.getResult()),
                () -> assertNull(retriedTask.getExecutionId()),
                () -> assertNull(retriedTask.getStartedAt()),
                () -> assertNull(retriedTask.getFinishedAt())
        );
    }

    @Test
    void retryFailedTask_whenAttemptsAreExhausted_shouldRejectRetry() {
        Task failedTask = createTask(TaskStatus.FAILED, 5);

        assertFalse(taskRetryService.retryFailedTask(failedTask.getId()));

        Task unchangedTask = taskRepository.findById(failedTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.FAILED, unchangedTask.getStatus()),
                () -> assertEquals(failedTask.getVersion(), unchangedTask.getVersion())
        );
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {"NEW", "IN_PROGRESS", "COMPLETED"})
    void retryFailedTask_whenTaskIsNotFailed_shouldRejectRetry(TaskStatus status) {
        Task task = createTask(status, status == TaskStatus.NEW ? 0 : 1);

        assertFalse(taskRetryService.retryFailedTask(task.getId()));

        Task unchangedTask = taskRepository.findById(task.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(status, unchangedTask.getStatus()),
                () -> assertEquals(task.getVersion(), unchangedTask.getVersion())
        );
    }

    @Test
    void retryFailedTask_whenTaskDoesNotExist_shouldThrowException() {
        assertThrows(TaskNotFoundException.class, () -> taskRetryService.retryFailedTask(1L));
    }

    @Test
    void retryFailedTask_whenTwoRequestsArrive_shouldRetryOnlyOnce() throws Exception {
        Task failedTask = createTask(TaskStatus.FAILED, 2);
        CyclicBarrier barrier = new CyclicBarrier(2);
        Callable<Boolean> retry = () -> {
            barrier.await(5, TimeUnit.SECONDS);
            return taskRetryService.retryFailedTask(failedTask.getId());
        };

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> first = executor.submit(retry);
            Future<Boolean> second = executor.submit(retry);
            assertNotEquals(first.get(30, TimeUnit.SECONDS), second.get(30, TimeUnit.SECONDS));
        }

        Task retriedTask = taskRepository.findById(failedTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, retriedTask.getStatus()),
                () -> assertEquals(2, retriedTask.getAttempts()),
                () -> assertEquals(failedTask.getVersion() + 1, retriedTask.getVersion())
        );
    }

    private Task createTask(TaskStatus status, int attempts) {
        Task task = new Task();
        task.setEventId(UUID.randomUUID());
        task.setName("task");
        task.setDuration(1000L);
        task.setStatus(status);
        task.setMaxAttempts(5);
        task.setAttempts(attempts);

        if (status != TaskStatus.NEW) {
            task.setExecutionId(UUID.randomUUID());
            task.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
            task.setProgress(50);
        }
        if (status == TaskStatus.IN_PROGRESS) {
            task.setLeaseUntil(taskRepository.currentTime().plusSeconds(3600));
        }
        if (status == TaskStatus.COMPLETED || status == TaskStatus.FAILED) {
            task.setFinishedAt(task.getStartedAt().plusSeconds(1));
            task.setProgress(status == TaskStatus.COMPLETED ? 100 : 50);
            task.setResult(status == TaskStatus.COMPLETED ? "Готово" : "Ошибка выполнения задачи");
        }

        return taskRepository.save(task);
    }

}
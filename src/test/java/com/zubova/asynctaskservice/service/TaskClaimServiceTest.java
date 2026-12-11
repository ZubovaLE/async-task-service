package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.config.MetricsConfig;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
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

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;

@DataJpaTest(properties = {
        "spring.datasource.hikari.connection-init-sql=SET lock_timeout = '5s'",
        "task.processing.lease-duration-ms=30000"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@Import(TaskClaimService.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class TaskClaimServiceTest {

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
    private TaskRepository taskRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void setUp() {
        taskRepository.deleteAllInBatch();
    }

    @Test
    void claimNextTask_whenNewTasksExist_shouldClaimTaskWithLowestId() {
        Task firstTask = createNewTask("task 1", 1000L);
        Task secondTask = createNewTask("task 2", 900L);

        TaskRun result = taskClaimService.claimNextTask().orElseThrow();

        Task claimedTask = taskRepository.findById(firstTask.getId()).orElseThrow();
        Task unclaimedTask = taskRepository.findById(secondTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(firstTask.getId(), result.id()),
                () -> assertEquals(firstTask.getDuration(), result.duration()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, claimedTask.getStatus()),
                () -> assertNotNull(claimedTask.getExecutionId()),
                () -> assertEquals(claimedTask.getExecutionId(), result.executionId()),
                () -> assertEquals(claimedTask.getEventId(), result.eventId()),
                () -> assertEquals(Duration.between(claimedTask.getCreatedAt(), claimedTask.getStartedAt()),
                        result.queueWaitDuration()),
                () -> assertNotNull(claimedTask.getStartedAt()),
                () -> assertNull(claimedTask.getFinishedAt()),
                () -> assertEquals(0, claimedTask.getProgress()),
                () -> assertNull(claimedTask.getResult()),
                () -> assertEquals(1, claimedTask.getAttempts()),
                () -> assertEquals(claimedTask.getStartedAt().plusSeconds(30), claimedTask.getLeaseUntil()),
                () -> assertEquals(TaskStatus.NEW, unclaimedTask.getStatus())
        );
    }

    @Test
    void claimNextTask_whenTwoWorkersClaimTwoTasks_shouldClaimDistinctTasks() throws Exception {
        Task firstTask = createNewTask("task 1", 1000L);
        Task secondTask = createNewTask("task 2", 900L);

        List<TaskRun> results = claimConcurrently().stream()
                .map(Optional::orElseThrow)
                .toList();

        Task firstClaimedTask = taskRepository.findById(firstTask.getId()).orElseThrow();
        Task secondClaimedTask = taskRepository.findById(secondTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, firstClaimedTask.getStatus()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, secondClaimedTask.getStatus()),
                () -> assertNotNull(firstClaimedTask.getExecutionId()),
                () -> assertNotNull(secondClaimedTask.getExecutionId()),
                () -> assertNotEquals(firstClaimedTask.getExecutionId(), secondClaimedTask.getExecutionId()),
                () -> assertEquals(1, firstClaimedTask.getAttempts()),
                () -> assertEquals(1, secondClaimedTask.getAttempts()),
                () -> assertThat(results).containsExactlyInAnyOrder(
                        new TaskRun(firstClaimedTask.getId(), firstClaimedTask.getEventId(),
                                firstClaimedTask.getExecutionId(), firstClaimedTask.getDuration(),
                                Duration.between(firstClaimedTask.getCreatedAt(), firstClaimedTask.getStartedAt())),
                        new TaskRun(secondClaimedTask.getId(), secondClaimedTask.getEventId(),
                                secondClaimedTask.getExecutionId(), secondClaimedTask.getDuration(),
                                Duration.between(secondClaimedTask.getCreatedAt(), secondClaimedTask.getStartedAt()))
                )
        );
    }

    @Test
    void claimNextTask_whenTwoWorkersClaimOneTask_shouldClaimOnlyOnce() throws Exception {
        Task task = createNewTask("task", 1000L);

        List<Optional<TaskRun>> results = claimConcurrently();

        Task claimedTask = taskRepository.findById(task.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.IN_PROGRESS, claimedTask.getStatus()),
                () -> assertNotNull(claimedTask.getExecutionId()),
                () -> assertEquals(1, claimedTask.getAttempts()),
                () -> assertThat(results).containsExactlyInAnyOrder(
                        Optional.of(new TaskRun(claimedTask.getId(), claimedTask.getEventId(),
                                claimedTask.getExecutionId(), claimedTask.getDuration(),
                                Duration.between(claimedTask.getCreatedAt(), claimedTask.getStartedAt()))),
                        Optional.empty()
                )
        );
    }

    @Test
    void claimNextTask_whenFirstTaskIsLocked_shouldSkipLockedTask() {
        Task firstTask = createNewTask("task 1", 1000L);
        Task secondTask = createNewTask("task 2", 900L);

        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

        transactionTemplate.executeWithoutResult(status -> {
            Task lockedTask = taskRepository.findAndLockFirstNewTask().orElseThrow();
            assertEquals(firstTask.getId(), lockedTask.getId());

            TaskRun result = taskClaimService.claimNextTask().orElseThrow();
            assertEquals(secondTask.getId(), result.id());
        });

        Task unclaimedTask = taskRepository.findById(firstTask.getId()).orElseThrow();
        Task claimedTask = taskRepository.findById(secondTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, unclaimedTask.getStatus()),
                () -> assertNull(unclaimedTask.getExecutionId()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, claimedTask.getStatus()),
                () -> assertNotNull(claimedTask.getExecutionId())
        );
    }

    @Test
    void claimNextTask_whenNoNewTasksExist_shouldReturnEmpty() {
        Task completedTask = createNewTask("task", 1000L);

        completedTask.setStatus(TaskStatus.COMPLETED);
        completedTask.setProgress(100);
        completedTask.setFinishedAt(taskRepository.currentTime());
        completedTask.setAttempts(1);
        taskRepository.save(completedTask);

        assertTrue(taskClaimService.claimNextTask().isEmpty());
    }

    @Test
    void claimNextTask_whenFirstTaskIsDelayed_shouldClaimAvailableTask() {
        Task delayedTask = createNewTask("delayed", 1000L);
        delayedTask.setAttempts(1);
        Instant nextRetryAt = taskRepository.currentTime().plusSeconds(3600);
        delayedTask.setNextRetryAt(nextRetryAt);
        taskRepository.save(delayedTask);

        Task availableTask = createNewTask("available", 1000L);

        TaskRun result = taskClaimService.claimNextTask().orElseThrow();

        Task unchangedDelayedTask = taskRepository.findById(delayedTask.getId()).orElseThrow();
        Task claimedTask = taskRepository.findById(availableTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(availableTask.getId(), result.id()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, claimedTask.getStatus()),
                () -> assertEquals(TaskStatus.NEW, unchangedDelayedTask.getStatus()),
                () -> assertEquals(1, unchangedDelayedTask.getAttempts()),
                () -> assertNull(unchangedDelayedTask.getExecutionId()),
                () -> assertEquals(nextRetryAt, unchangedDelayedTask.getNextRetryAt())
        );
    }

    @Test
    void claimNextTask_whenRetryIsDueAndOneAttemptRemains_shouldClaimLastAttempt() {
        Instant now = taskRepository.currentTime();
        Task retryTask = createNewTask("retry", 1000L, now.minusSeconds(60));
        Instant readyAt = now.minusSeconds(10);
        int maxAttempts = retryTask.getMaxAttempts();
        retryTask.setAttempts(maxAttempts - 1);
        retryTask.setNextRetryAt(readyAt);
        taskRepository.save(retryTask);

        TaskRun result = taskClaimService.claimNextTask().orElseThrow();

        Task claimedTask = taskRepository.findById(retryTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(retryTask.getId(), result.id()),
                () -> assertEquals(TaskStatus.IN_PROGRESS, claimedTask.getStatus()),
                () -> assertEquals(maxAttempts, claimedTask.getAttempts()),
                () -> assertEquals(maxAttempts, claimedTask.getMaxAttempts()),
                () -> assertEquals(Duration.between(readyAt, claimedTask.getStartedAt()), result.queueWaitDuration()),
                () -> assertNull(claimedTask.getNextRetryAt())
        );
    }

    @Test
    void claimNextTask_whenAttemptsAreExhausted_shouldReturnEmpty() {
        Task exhaustedTask = createNewTask("exhausted", 1000L);
        int maxAttempts = exhaustedTask.getMaxAttempts();
        exhaustedTask.setAttempts(maxAttempts);
        taskRepository.save(exhaustedTask);

        assertTrue(taskClaimService.claimNextTask().isEmpty());

        Task unchangedTask = taskRepository.findById(exhaustedTask.getId()).orElseThrow();

        assertAll(
                () -> assertEquals(TaskStatus.NEW, unchangedTask.getStatus()),
                () -> assertEquals(maxAttempts, unchangedTask.getAttempts()),
                () -> assertEquals(maxAttempts, unchangedTask.getMaxAttempts()),
                () -> assertNull(unchangedTask.getExecutionId())
        );
    }

    @Test
    void queueMetrics_whenNoTasksExist_shouldReturnZero() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            new MetricsConfig().taskQueueMetrics(taskRepository).bindTo(registry);

            assertAll(
                    () -> assertEquals(0.0, registry.get("task.queue.size").gauge().value()),
                    () -> assertEquals(0.0, registry.get("task.queue.oldest.age").gauge().value()),
                    () -> assertEquals(0.0, registry.get("task.oldest.unfinished.age").gauge().value()),
                    () -> assertEquals(0.0, registry.get("task.expired").gauge().value())
            );
        } finally {
            registry.close();
        }
    }

    @Test
    void queueMetrics_whenTasksHaveDifferentStates_shouldReflectQueueAndExpiredLeases() {
        Instant now = taskRepository.currentTime();
        createNewTask("ready", 1000L, now.minusSeconds(60));

        Instant retryReadyAt = now.minusSeconds(120);
        Task retry = createNewTask("retry", 1000L, now.minusSeconds(600));
        retry.setAttempts(1);
        retry.setNextRetryAt(retryReadyAt);
        taskRepository.save(retry);

        Task delayed = createNewTask("delayed", 1000L, now.minusSeconds(1000));
        delayed.setAttempts(1);
        delayed.setNextRetryAt(now.plusSeconds(600));
        taskRepository.save(delayed);

        Task exhausted = createNewTask("exhausted", 1000L, now.minusSeconds(900));
        exhausted.setAttempts(exhausted.getMaxAttempts());
        taskRepository.save(exhausted);

        Instant oldestUnfinishedAt = now.minusSeconds(1200);
        Task expired = createNewTask("expired", 1000L, oldestUnfinishedAt);
        expired.setStatus(TaskStatus.IN_PROGRESS);
        expired.setExecutionId(UUID.randomUUID());
        expired.setStartedAt(now.minusSeconds(60));
        expired.setAttempts(1);
        expired.setLeaseUntil(now.minusSeconds(1));
        taskRepository.save(expired);

        Task running = createNewTask("running", 1000L, now.minusSeconds(300));
        running.setStatus(TaskStatus.IN_PROGRESS);
        running.setExecutionId(UUID.randomUUID());
        running.setStartedAt(now);
        running.setAttempts(1);
        running.setLeaseUntil(now.plusSeconds(600));
        taskRepository.save(running);

        Task completed = createNewTask("completed", 1000L, now.minusSeconds(2000));
        completed.setStatus(TaskStatus.COMPLETED);
        completed.setAttempts(1);
        completed.setProgress(100);
        completed.setFinishedAt(now);
        taskRepository.save(completed);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            new MetricsConfig().taskQueueMetrics(taskRepository).bindTo(registry);

            double readyAge = registry.get("task.queue.oldest.age").gauge().value();
            double unfinishedAge = registry.get("task.oldest.unfinished.age").gauge().value();
            Instant after = taskRepository.currentTime();

            assertAll(
                    () -> assertEquals(4.0, registry.get("task.queue.size").gauge().value()),
                    () -> assertEquals(1.0, registry.get("task.expired").gauge().value()),
                    () -> assertThat(readyAge).isBetween(120.0,
                            Duration.between(retryReadyAt, after).toMillis() / 1000.0 + 0.001),
                    () -> assertThat(unfinishedAge).isBetween(1200.0,
                            Duration.between(oldestUnfinishedAt, after).toMillis() / 1000.0 + 0.001)
            );
        } finally {
            registry.close();
        }
    }

    private List<Optional<TaskRun>> claimConcurrently() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);

        Callable<Optional<TaskRun>> claim = () -> {
            barrier.await(5, TimeUnit.SECONDS);
            return taskClaimService.claimNextTask();
        };

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Optional<TaskRun>> first = executor.submit(claim);
            Future<Optional<TaskRun>> second = executor.submit(claim);
            return List.of(
                    first.get(30, TimeUnit.SECONDS),
                    second.get(30, TimeUnit.SECONDS)
            );
        }
    }

    private Task createNewTask(String name, long duration) {
        return createNewTask(name, duration, taskRepository.currentTime());
    }

    private Task createNewTask(String name, long duration, Instant createdAt) {
        Task task = new Task();
        task.setCreatedAt(createdAt);
        task.setEventId(UUID.randomUUID());
        task.setStatus(TaskStatus.NEW);
        task.setName(name);
        task.setDuration(duration);
        task.setMaxAttempts(5);
        return taskRepository.save(task);
    }

}
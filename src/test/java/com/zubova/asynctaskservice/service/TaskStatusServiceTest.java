package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.metrics.TaskMetrics;
import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.dao.DataAccessResourceFailureException;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TaskStatusServiceTest {

    @Mock
    private TaskUpdateService taskUpdateService;

    private SimpleMeterRegistry meterRegistry;
    private TaskMetrics taskMetrics;
    private TaskStatusService taskStatusService;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        taskMetrics = new TaskMetrics(meterRegistry);
        taskStatusService = new TaskStatusService(taskUpdateService, taskMetrics, 60_000L, 120_000L);
    }

    @AfterEach
    void tearDown() {
        meterRegistry.close();
    }

    @Test
    void executeTask_whenTaskCompletes_shouldSaveSuccessfulResult() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 100L, Duration.ofSeconds(2));
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenAnswer(invocation -> {
                    assertEquals(run.eventId().toString(), MDC.get("eventId"));
                    assertEquals(run.id().toString(), MDC.get("taskId"));
                    assertEquals(run.executionId().toString(), MDC.get("executionId"));
                    return true;
                });

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.queue.wait.duration").timer().count());
        assertEquals(2.0, meterRegistry.get("task.queue.wait.duration").timer().totalTime(TimeUnit.SECONDS));
        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertTrue(meterRegistry.get("task.execution.duration").timer().totalTime(TimeUnit.NANOSECONDS) > 0);
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
        assertNull(MDC.get("eventId"));
        assertNull(MDC.get("taskId"));
        assertNull(MDC.get("executionId"));
    }

    @Test
    void executeTask_whenProgressIncreases_shouldSaveProgressOnlyAfterMinimumIncrease() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 5000L, Duration.ofSeconds(2));
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateProgress(eq(run.id()), eq(run.executionId()), anyInt()))
                .thenReturn(true);
        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenReturn(true);

        taskStatusService.executeTask(run);

        ArgumentCaptor<Integer> progressCaptor = ArgumentCaptor.forClass(Integer.class);

        verify(taskUpdateService, times(2))
                .updateProgress(eq(run.id()), eq(run.executionId()), progressCaptor.capture());
        assertEquals(List.of(40, 80), progressCaptor.getAllValues());

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenProgressUpdateIsRejected_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 2000L, Duration.ofSeconds(2));

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50)).thenReturn(false);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(1.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenUnexpectedExceptionOccurs_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 2000L, Duration.ofSeconds(2));

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50))
                .thenThrow(new IllegalStateException("Unexpected error"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenDatabaseIsUnavailable_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 2000L, Duration.ofSeconds(2));

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenThreadIsInterrupted_shouldStopExecutionAndRestoreInterruptFlag() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 2000L, Duration.ofSeconds(2));

        try {
            Thread.currentThread().interrupt();

            taskStatusService.executeTask(run);

            assertTrue(Thread.currentThread().isInterrupted());
            verifyNoInteractions(taskUpdateService);
        } finally {
            Thread.interrupted();
        }

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenFinalUpdateIsRejected_shouldRecordConflict() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 100L, Duration.ofSeconds(2));
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenReturn(false);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(1.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenFinalUpdateFails_shouldNotPropagateException() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 100L, Duration.ofSeconds(2));
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        assertDoesNotThrow(() -> taskStatusService.executeTask(run));

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(1.0, meterRegistry.get("task.result.errors").counter().count());
        assertNull(MDC.get("eventId"));
        assertNull(MDC.get("taskId"));
        assertNull(MDC.get("executionId"));
    }

    @Test
    void executeTask_whenTaskIsRunning_shouldRenewLeaseIndependentlyOfProgress() {
        taskStatusService = new TaskStatusService(taskUpdateService, taskMetrics, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 200L, Duration.ofSeconds(2));
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateLeaseUntil(run.id(), run.executionId())).thenReturn(true);
        when(taskUpdateService.updateProgress(eq(run.id()), eq(run.executionId()), anyInt())).thenReturn(true);
        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenReturn(true);

        taskStatusService.executeTask(run);

        verify(taskUpdateService, atLeast(4)).updateLeaseUntil(run.id(), run.executionId());
        verify(taskUpdateService, times(3)).updateProgress(eq(run.id()), eq(run.executionId()), anyInt());
        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenLeaseRenewalIsRejected_shouldStopExecution() {
        taskStatusService = new TaskStatusService(taskUpdateService, taskMetrics, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 200L, Duration.ofSeconds(2));

        when(taskUpdateService.updateLeaseUntil(run.id(), run.executionId())).thenReturn(false);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateLeaseUntil(run.id(), run.executionId());
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(1.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @Test
    void executeTask_whenLeaseRenewalFails_shouldStopExecution() {
        taskStatusService = new TaskStatusService(taskUpdateService, taskMetrics, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), UUID.randomUUID(), 200L, Duration.ofSeconds(2));

        when(taskUpdateService.updateLeaseUntil(run.id(), run.executionId()))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateLeaseUntil(run.id(), run.executionId());
        verifyNoMoreInteractions(taskUpdateService);

        assertEquals(1L, meterRegistry.get("task.execution.duration").timer().count());
        assertEquals(0.0, meterRegistry.get("task.conflicts").counter().count());
        assertEquals(0.0, meterRegistry.get("task.result.errors").counter().count());
    }

    @ParameterizedTest
    @CsvSource({
            "0, 30000",
            "-1, 30000",
            "5000, 5000",
            "5001, 5000"
    })
    void constructor_whenHeartbeatIntervalIsInvalid_shouldThrowException(long heartbeatIntervalMs,
                                                                         long leaseDurationMs) {
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskStatusService(taskUpdateService, taskMetrics, heartbeatIntervalMs, leaseDurationMs)
        );
    }

}
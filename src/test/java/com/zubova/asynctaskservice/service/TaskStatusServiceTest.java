package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.model.TaskRun;
import com.zubova.asynctaskservice.model.TaskStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TaskStatusServiceTest {

    @Mock
    private TaskUpdateService taskUpdateService;

    private TaskStatusService taskStatusService;

    @BeforeEach
    void setUp() {
        taskStatusService = new TaskStatusService(taskUpdateService, 60_000L, 120_000L);
    }

    @Test
    void executeTask_whenTaskCompletes_shouldSaveSuccessfulResult() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 100L);
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenReturn(true);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenProgressIncreases_shouldSaveProgressOnlyAfterMinimumIncrease() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 5000L);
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
    }

    @Test
    void executeTask_whenProgressUpdateIsRejected_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 2000L);

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50)).thenReturn(false);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenUnexpectedExceptionOccurs_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 2000L);

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50))
                .thenThrow(new IllegalStateException("Unexpected error"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenDatabaseIsUnavailable_shouldStopExecution() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 2000L);

        when(taskUpdateService.updateProgress(run.id(), run.executionId(), 50))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateProgress(run.id(), run.executionId(), 50);
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenThreadIsInterrupted_shouldStopExecutionAndRestoreInterruptFlag() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 2000L);

        try {
            Thread.currentThread().interrupt();

            taskStatusService.executeTask(run);

            assertTrue(Thread.currentThread().isInterrupted());
            verifyNoInteractions(taskUpdateService);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void executeTask_whenFinalUpdateFails_shouldNotPropagateException() {
        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 100L);
        String result = "Задача выполнена успешно";

        when(taskUpdateService.updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        assertDoesNotThrow(() -> taskStatusService.executeTask(run));

        verify(taskUpdateService).updateTaskStatus(run.id(), run.executionId(), TaskStatus.COMPLETED, 100, result);
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenTaskIsRunning_shouldRenewLeaseIndependentlyOfProgress() {
        taskStatusService = new TaskStatusService(taskUpdateService, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 200L);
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
    }

    @Test
    void executeTask_whenLeaseRenewalIsRejected_shouldStopExecution() {
        taskStatusService = new TaskStatusService(taskUpdateService, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 200L);

        when(taskUpdateService.updateLeaseUntil(run.id(), run.executionId())).thenReturn(false);

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateLeaseUntil(run.id(), run.executionId());
        verifyNoMoreInteractions(taskUpdateService);
    }

    @Test
    void executeTask_whenLeaseRenewalFails_shouldStopExecution() {
        taskStatusService = new TaskStatusService(taskUpdateService, 10L, 30_000L);

        TaskRun run = new TaskRun(1L, UUID.randomUUID(), 200L);

        when(taskUpdateService.updateLeaseUntil(run.id(), run.executionId()))
                .thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        taskStatusService.executeTask(run);

        verify(taskUpdateService).updateLeaseUntil(run.id(), run.executionId());
        verifyNoMoreInteractions(taskUpdateService);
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
                () -> new TaskStatusService(taskUpdateService, heartbeatIntervalMs, leaseDurationMs)
        );
    }

}
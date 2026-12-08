package com.zubova.asynctaskservice.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Component
public class TaskMetrics {

    private final Counter recoveredTasks;
    private final Counter resultErrors;
    private final Counter conflicts;
    private final Timer executionDuration;
    private final Timer queueWaitDuration;

    public TaskMetrics(MeterRegistry registry) {
        this.recoveredTasks = Counter.builder("task.recovered")
                .description("Number of tasks recovered after lease expiration")
                .register(registry);

        this.resultErrors = Counter.builder("task.result.errors")
                .description("Number of errors while saving task results")
                .register(registry);

        this.conflicts = Counter.builder("task.conflicts")
                .description("Number of rejected conditional task updates")
                .register(registry);

        this.executionDuration = Timer.builder("task.execution.duration")
                .description("Task execution attempt duration")
                .register(registry);

        this.queueWaitDuration = Timer.builder("task.queue.wait.duration")
                .description("Time from task availability to claim")
                .register(registry);
    }

    public void recordRecoveredTasks(int count) {
        recoveredTasks.increment(count);
    }

    public void recordResultError() {
        resultErrors.increment();
    }

    public void recordConflict() {
        conflicts.increment();
    }

    public void recordQueueWaitDuration(Duration duration) {
        queueWaitDuration.record(duration);
    }

    public void recordExecutionDuration(long durationNanos) {
        executionDuration.record(durationNanos, TimeUnit.NANOSECONDS);
    }

}
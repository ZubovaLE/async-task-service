package com.zubova.asynctaskservice.config;

import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
public class MetricsConfig {

    @Bean
    public MeterBinder workerPoolMetrics(ThreadPoolExecutor taskExecutor) {
        return registry -> {
            Gauge.builder("task.worker.active", taskExecutor, ThreadPoolExecutor::getActiveCount)
                    .description("Active worker loops")
                    .register(registry);

            Gauge.builder("task.worker.capacity", taskExecutor, ThreadPoolExecutor::getMaximumPoolSize)
                    .description("Configured worker capacity")
                    .register(registry);
        };
    }

    @Bean
    public MeterBinder taskQueueMetrics(TaskRepository taskRepository) {
        return registry -> {
            Gauge.builder("task.queue.size", taskRepository, repository -> repository.countByStatus(TaskStatus.NEW))
                    .description("Number of tasks in NEW state")
                    .register(registry);

            Gauge.builder("task.queue.oldest.age", taskRepository, TaskRepository::findOldestReadyTaskAge)
                    .description("Waiting time of the oldest ready task")
                    .baseUnit("seconds")
                    .register(registry);

            Gauge.builder("task.oldest.unfinished.age",
                            taskRepository, TaskRepository::findOldestUnfinishedTaskAge)
                    .description("Age of the oldest unfinished task")
                    .baseUnit("seconds")
                    .register(registry);

            Gauge.builder("task.expired",
                            taskRepository, TaskRepository::countExpiredTasks)
                    .description("Number of tasks with expired leases")
                    .register(registry);
        };
    }

}
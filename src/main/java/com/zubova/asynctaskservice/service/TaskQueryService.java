package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.dto.TaskResponseDTO;
import com.zubova.asynctaskservice.exception.TaskNotFoundException;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TaskQueryService {

    private final TaskRepository taskRepository;

    @Transactional(readOnly = true, timeout = 5)
    public TaskResponseDTO findById(Long id) {
        Task task = taskRepository.findById(id).orElseThrow(() -> new TaskNotFoundException(id));
        return toResponse(task);
    }

    @Transactional(readOnly = true, timeout = 5)
    public TaskResponseDTO findByEventId(UUID eventId) {
        Task task = taskRepository.findByEventId(eventId).orElseThrow(() -> new TaskNotFoundException(eventId));
        return toResponse(task);
    }

    private TaskResponseDTO toResponse(Task task) {
        return new TaskResponseDTO(
                task.getId(),
                task.getEventId(),
                task.getName(),
                task.getDuration(),
                task.getStatus(),
                task.getProgress(),
                task.getResult(),
                task.getCreatedAt(),
                task.getStartedAt(),
                task.getFinishedAt(),
                task.getAttempts(),
                task.getMaxAttempts(),
                task.getLeaseUntil(),
                task.getNextRetryAt()
        );
    }

}
package com.zubova.asynctaskservice.service;

import com.zubova.asynctaskservice.dto.TaskRequestDTO;
import com.zubova.asynctaskservice.exception.InvalidTaskMessageException;
import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class TaskRegistrationService {

    private final TaskRepository taskRepository;

    @Value("${task.processing.max-attempts:5}")
    private int maxAttempts;

    @Transactional(timeout = 5)
    public void register(TaskRequestDTO dto) {
        String normalizedName = dto.name().strip();
        int inserted = taskRepository.insertIfAbsent(dto.eventId(), normalizedName, dto.duration(), maxAttempts);

        if (inserted == 0) {
            Task existing = taskRepository.findByEventId(dto.eventId())
                    .orElseThrow(() -> new IllegalStateException("Запись события не найдена"));

            if (!existing.getName().equals(normalizedName) || !existing.getDuration().equals(dto.duration())) {
                throw new InvalidTaskMessageException("eventId уже зарегистрирован с другими параметрами");
            }
        }
    }

}
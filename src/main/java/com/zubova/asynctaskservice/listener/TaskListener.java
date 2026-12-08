package com.zubova.asynctaskservice.listener;

import com.zubova.asynctaskservice.dto.TaskRequestDTO;
import com.zubova.asynctaskservice.exception.InvalidTaskMessageException;
import com.zubova.asynctaskservice.service.TaskRegistrationService;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Set;

@Component
@Slf4j
@RequiredArgsConstructor
public class TaskListener {

    private final Validator validator;
    private final TaskRegistrationService taskRegistrationService;

    @KafkaListener(
            topics = "${kafka.topic:tasks}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void receive(ConsumerRecord<String, TaskRequestDTO> record) {
        TaskRequestDTO dto = record.value();
        if (dto == null) {
            throw new InvalidTaskMessageException("Сообщение не содержит задачу");
        }

        Set<ConstraintViolation<TaskRequestDTO>> violations = validator.validate(dto);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        if (record.key() != null && !record.key().equals(dto.eventId().toString())) {
            throw new InvalidTaskMessageException("Ключ Kafka не совпадает с eventId");
        }

        try (MDC.MDCCloseable context  = MDC.putCloseable("eventId", dto.eventId().toString())) {
            taskRegistrationService.register(dto);
            log.info("Регистрация события обработана");
        }

    }

}
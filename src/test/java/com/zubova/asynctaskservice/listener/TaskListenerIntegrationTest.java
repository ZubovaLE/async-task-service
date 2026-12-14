package com.zubova.asynctaskservice.listener;

import com.zubova.asynctaskservice.model.Task;
import com.zubova.asynctaskservice.model.TaskStatus;
import com.zubova.asynctaskservice.repository.TaskRepository;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.kafka.consumer.group-id=task-listener-integration-test",
        "kafka.topic=tasks",
        "worker.pool.size=1",
        "spring.datasource.hikari.data-source-properties[connectTimeout]=3",
        "spring.datasource.hikari.data-source-properties[socketTimeout]=3"
})
@AutoConfigureMockMvc
@Testcontainers
@Import(TaskListenerIntegrationTest.Topics.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class TaskListenerIntegrationTest {

    private static final String TOPIC = "tasks";
    private static final String DLT = "tasks.DLT";
    private static final String GROUP_ID = "task-listener-integration-test";
    private static final int PARTITION = 0;
    private static final TopicPartition DLT_PARTITION = new TopicPartition(DLT, PARTITION);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Container
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    private static final ConfluentKafkaContainer KAFKA = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.6.15")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    private KafkaProducer<String, String> producer;
    private Admin admin;

    @BeforeEach
    void setUp() {
        listenerRegistry.getListenerContainers().forEach(
                container -> ContainerTestUtils.waitForAssignment(container, 3));

        producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"
        ));
        admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()
        ));
    }

    @AfterEach
    void tearDown() {
        try {
            if (producer != null) {
                producer.close(Duration.ofSeconds(5));
            }
        } finally {
            if (admin != null) {
                admin.close(Duration.ofSeconds(5));
            }
        }
    }

    @Test
    void receive_whenDuplicateEvent_shouldExecuteTaskOnceAndExposeResult() throws Exception {
        UUID eventId = UUID.randomUUID();
        String payload = payload(eventId, "task", 1000);
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();

        send(eventId.toString(), payload);
        RecordMetadata duplicate = send(eventId.toString(), payload);

        awaitCommitted(duplicate);
        Task task = awaitCompletedTask(eventId);

        assertAll(
                () -> assertEquals(taskCount + 1, taskRepository.count()),
                () -> assertEquals("task", task.getName()),
                () -> assertEquals(1000L, task.getDuration()),
                () -> assertEquals(1, task.getAttempts()),
                () -> assertEquals(100, task.getProgress()),
                () -> assertEquals(dltOffset, dltEndOffset())
        );

        mockMvc.perform(get("/api/tasks/by-event-id/{eventId}", eventId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(task.getId()))
                .andExpect(jsonPath("$.eventId").value(eventId.toString()))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.progress").value(100))
                .andExpect(jsonPath("$.attempts").value(1));
    }

    @Test
    void receive_whenConflictingEvent_shouldPublishToDltAndPreserveTask() throws Exception {
        UUID eventId = UUID.randomUUID();
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();

        send(eventId.toString(), payload(eventId, "original", 1000));
        RecordMetadata conflict = send(eventId.toString(), payload(eventId, "changed", 2000));

        assertDeadLetter(conflict, eventId.toString(), dltOffset);
        Task task = awaitCompletedTask(eventId);

        assertAll(
                () -> assertEquals(taskCount + 1, taskRepository.count()),
                () -> assertEquals("original", task.getName()),
                () -> assertEquals(1000L, task.getDuration()),
                () -> assertEquals(1, task.getAttempts())
        );
    }

    @Test
    void receive_whenPayloadViolatesConstraints_shouldPublishToDlt() throws Exception {
        UUID eventId = UUID.randomUUID();
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();

        RecordMetadata invalid = send(eventId.toString(), payload(eventId, "task", 0));

        assertDeadLetter(invalid, eventId.toString(), dltOffset);
        assertAll(
                () -> assertTrue(taskRepository.findByEventId(eventId).isEmpty()),
                () -> assertEquals(taskCount, taskRepository.count())
        );
    }

    @Test
    void receive_whenKeyDoesNotMatchEventId_shouldPublishToDlt() throws Exception {
        UUID eventId = UUID.randomUUID();
        String key = UUID.randomUUID().toString();
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();

        RecordMetadata invalid = send(key, payload(eventId, "task", 1000));

        assertDeadLetter(invalid, key, dltOffset);
        assertAll(
                () -> assertTrue(taskRepository.findByEventId(eventId).isEmpty()),
                () -> assertEquals(taskCount, taskRepository.count())
        );
    }

    @Test
    void receive_whenJsonIsMalformed_shouldPublishOriginalPayloadToDlt() throws Exception {
        String key = UUID.randomUUID().toString();
        String malformed = "{invalid-json";
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();

        RecordMetadata invalid = send(key, malformed);

        ConsumerRecord<String, String> deadLetter = assertDeadLetter(invalid, key, dltOffset);
        assertAll(
                () -> assertEquals(malformed, deadLetter.value()),
                () -> assertEquals(taskCount, taskRepository.count())
        );

        UUID nextEventId = UUID.randomUUID();
        RecordMetadata next = send(nextEventId.toString(), payload(nextEventId, "task", 1000));
        awaitCommitted(next);
        awaitCompletedTask(nextEventId);
        assertEquals(taskCount + 1, taskRepository.count());
        assertEquals(dltOffset + 1, dltEndOffset());
    }

    @Test
    void receive_whenDatabaseIsUnavailable_shouldRetryUntilDatabaseRecovers() throws Exception {
        UUID eventId = UUID.randomUUID();
        long taskCount = taskRepository.count();
        long dltOffset = dltEndOffset();
        String containerId = POSTGRES.getContainerId();

        RecordMetadata metadata;

        POSTGRES.getDockerClient().pauseContainerCmd(containerId).exec();

        try {
            metadata = send(
                    eventId.toString(),
                    payload(eventId, "task", 1000)
            );

            await().atMost(Duration.ofSeconds(45)).until(() ->
                    listenerRegistry.getListenerContainers().stream()
                            .anyMatch(container -> container.isPauseRequested()
                                    || container.getContainerFor(TOPIC, PARTITION).isPauseRequested())
            );

            OffsetAndMetadata committed = admin.listConsumerGroupOffsets(GROUP_ID)
                    .partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS)
                    .get(new TopicPartition(TOPIC, PARTITION));

            assertTrue(committed == null || committed.offset() <= metadata.offset());
            assertEquals(dltOffset, dltEndOffset());
        } finally {
            POSTGRES.getDockerClient().unpauseContainerCmd(containerId).exec();
        }

        awaitCommitted(metadata);
        Task task = awaitCompletedTask(eventId);

        assertAll(
                () -> assertEquals(taskCount + 1, taskRepository.count()),
                () -> assertEquals(1, task.getAttempts()),
                () -> assertEquals(100, task.getProgress()),
                () -> assertEquals(dltOffset, dltEndOffset())
        );
    }

    private RecordMetadata send(String key, String payload) throws Exception {
        return producer.send(new ProducerRecord<>(TOPIC, PARTITION, key, payload))
                .get(10, TimeUnit.SECONDS);
    }

    private String payload(UUID eventId, String name, long duration) {
        return """
                {"eventId":"%s","name":"%s","duration":%d}
                """.formatted(eventId, name, duration);
    }

    private void awaitCommitted(RecordMetadata metadata) {
        TopicPartition partition = new TopicPartition(metadata.topic(), metadata.partition());

        await().atMost(TIMEOUT).untilAsserted(() -> {
            OffsetAndMetadata committed = admin.listConsumerGroupOffsets(GROUP_ID)
                    .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
            assertNotNull(committed);
            assertTrue(committed.offset() >= metadata.offset() + 1);
        });
    }

    private Task awaitCompletedTask(UUID eventId) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            Task task = taskRepository.findByEventId(eventId).orElseThrow(AssertionError::new);
            assertEquals(TaskStatus.COMPLETED, task.getStatus());
        });
        return taskRepository.findByEventId(eventId).orElseThrow();
    }

    private long dltEndOffset() throws Exception {
        return admin.listOffsets(Map.of(DLT_PARTITION, OffsetSpec.latest()))
                .partitionResult(DLT_PARTITION).get(10, TimeUnit.SECONDS).offset();
    }

    private ConsumerRecord<String, String> assertDeadLetter(RecordMetadata source, String key, long dltOffset)
            throws Exception {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false
        ))) {
            consumer.assign(List.of(DLT_PARTITION));
            consumer.seek(DLT_PARTITION, dltOffset);

            ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, DLT, TIMEOUT);

            assertAll(
                    () -> assertEquals(key, record.key()),
                    () -> assertEquals(source.partition(), record.partition()),
                    () -> assertEquals(source.topic(), new String(
                            record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(), StandardCharsets.UTF_8)),
                    () -> assertEquals(source.offset(), ByteBuffer.wrap(
                            record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET).value()).getLong()),
                    () -> assertNotNull(record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN))
            );

            awaitCommitted(source);
            assertEquals(dltOffset + 1, dltEndOffset());
            return record;
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Topics {
        @Bean
        KafkaAdmin.NewTopics testTopics() {
            return new KafkaAdmin.NewTopics(
                    new NewTopic(TOPIC, 3, (short) 1),
                    new NewTopic(DLT, 3, (short) 1)
            );
        }
    }

}
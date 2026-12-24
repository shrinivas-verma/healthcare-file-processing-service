package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.enums.InboxRegistrationResult;
import com.shrinivas.healthcare_file_processing_service.exception.InvalidEventException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shrinivas.healthcare_file_processing_service.model.InboxEvent;
import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;
import com.shrinivas.healthcare_file_processing_service.repository.InboxEventRepository;
import com.shrinivas.healthcare_file_processing_service.repository.FileProcessingTaskRepository;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
class InboxRegistrationServiceTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine").withDatabaseName("processing_test").withUsername("test").withPassword("test");
    @Autowired
    private InboxRegistrationService registrationService;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private InboxEventRepository inboxRepository;

    @Autowired
    private FileProcessingTaskRepository taskRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void cleanDatabase() {
        jdbcClient.sql("DELETE FROM file_processing_task").update();
        jdbcClient.sql("DELETE FROM inbox_event").update();
    }


    @Test
    void shouldRegisterNewEventAndCreateTask() {
        FileUploadedEventPayload event = createEvent(UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT");

        InboxRegistrationResult result = registrationService.register(createRecord(event, 0L));

        assertThat(result).isEqualTo(InboxRegistrationResult.REGISTERED);

        assertThat(countInboxEvents()).isEqualTo(1);

        assertThat(countProcessingTasks()).isEqualTo(1);


        String status = jdbcClient.sql("""
                SELECT status
                FROM file_processing_task
                WHERE job_id = :jobId
                """).param("jobId", event.jobId()).query(String.class).single();

        assertThat(status).isEqualTo("PENDING");
    }


    @Test
    void shouldIgnoreDuplicateEvent() {

        FileUploadedEventPayload event = createEvent(UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT");


        InboxRegistrationResult firstResult = registrationService.register(createRecord(event, 0L));

        InboxRegistrationResult secondResult = registrationService.register(createRecord(event, 1L));

        assertThat(firstResult).isEqualTo(InboxRegistrationResult.REGISTERED);

        assertThat(secondResult).isEqualTo(InboxRegistrationResult.DUPLICATE);

        assertThat(countInboxEvents()).isEqualTo(1);

        assertThat(countProcessingTasks()).isEqualTo(1);
    }


    @Test
    void shouldRollbackInboxWhenTaskCannotBeCreated() {

        UUID jobId = UUID.randomUUID();

        FileUploadedEventPayload firstEvent = createEvent(UUID.randomUUID(), jobId, "PATIENT_IMPORT");

        registrationService.register(createRecord(firstEvent, 0L));

        FileUploadedEventPayload conflictingEvent = createEvent(UUID.randomUUID(), jobId, "PATIENT_IMPORT");


        assertThatThrownBy(() -> registrationService.register(createRecord(conflictingEvent, 1L))).isInstanceOf(InvalidEventException.class);

        assertThat(countInboxEvents()).isEqualTo(1);

        assertThat(countProcessingTasks()).isEqualTo(1);


        Long conflictingInboxCount = jdbcClient.sql("""
                        SELECT COUNT(*)
                        FROM inbox_event
                        WHERE event_id = :eventId
                        """)

                .param("eventId", conflictingEvent.eventId())

                .query(Long.class)

                .single();

        assertThat(conflictingInboxCount).isZero();
    }


    @Test
    void shouldRejectSameEventIdWithDifferentPayload() {

        UUID eventId = UUID.randomUUID();

        UUID jobId = UUID.randomUUID();

        FileUploadedEventPayload firstEvent = createEvent(eventId, jobId, "PATIENT_IMPORT");

        registrationService.register(createRecord(firstEvent, 0L));

        FileUploadedEventPayload conflictingEvent = createEvent(eventId, jobId, "CLAIM_IMPORT");

        assertThatThrownBy(() -> registrationService.register(createRecord(conflictingEvent, 1L))).isInstanceOf(InvalidEventException.class);

        assertThat(countInboxEvents()).isEqualTo(1);

        assertThat(countProcessingTasks()).isEqualTo(1);
    }


    @Test
    void shouldRejectInvalidKafkaMessageKey() {

        FileUploadedEventPayload event = createEvent(UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT");

        ConsumerRecord<String, FileUploadedEventPayload> record = new ConsumerRecord<>("healthcare.file-uploaded", 0, 0L, "incorrect-key", event);


        assertThatThrownBy(() -> registrationService.register(record)).isInstanceOf(InvalidEventException.class);

        assertThat(countInboxEvents()).isZero();

        assertThat(countProcessingTasks()).isZero();
    }


    @Test
    void shouldHandleConcurrentDuplicateEvents() throws Exception {

        FileUploadedEventPayload event = createEvent(UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT");

        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch readyLatch = new CountDownLatch(2);

        CountDownLatch startLatch = new CountDownLatch(1);

        try {
            Future<InboxRegistrationResult> firstFuture = executor.submit(() -> {
                readyLatch.countDown();
                startLatch.await();
                return registrationService.register(createRecord(event, 0L));
            });

            Future<InboxRegistrationResult> secondFuture = executor.submit(() -> {

                readyLatch.countDown();

                startLatch.await();

                return registrationService.register(createRecord(event, 1L));
            });

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();

            startLatch.countDown();

            List<InboxRegistrationResult> results = List.of(firstFuture.get(20, TimeUnit.SECONDS), secondFuture.get(20, TimeUnit.SECONDS));

            assertThat(results).containsExactlyInAnyOrder(InboxRegistrationResult.REGISTERED, InboxRegistrationResult.DUPLICATE);

            assertThat(countInboxEvents()).isEqualTo(1);

            assertThat(countProcessingTasks()).isEqualTo(1);

        } finally {

            executor.shutdownNow();
        }
    }

    @Test
    void shouldRetrieveRegisteredInboxEventAndTaskUsingJpa() {

        FileUploadedEventPayload event = createEvent(

                UUID.randomUUID(),

                UUID.randomUUID(),

                "PATIENT_IMPORT");


        registrationService.register(createRecord(event, 0L));


        InboxEvent inboxEvent = inboxRepository.findById(event.eventId()).orElseThrow();


        FileProcessingTask task = taskRepository.findByJobId(event.jobId()).orElseThrow();


        assertThat(inboxEvent.getEventId()).isEqualTo(event.eventId());

        assertThat(inboxEvent.getEventType()).isEqualTo("FILE_UPLOADED");

        assertThat(inboxEvent.getOrganizationId()).isEqualTo(event.organizationId());

        assertThat(inboxEvent.getReceivedAt()).isNotNull();


        assertThat(task.getJobId()).isEqualTo(event.jobId());

        assertThat(task.getFileId()).isEqualTo(event.fileId());

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.PENDING);

        assertThat(task.getAttemptCount()).isZero();

        assertThat(task.getCreatedAt()).isNotNull();


        FileUploadedEventPayload storedPayload = objectMapper.convertValue(

                inboxEvent.getPayload(),

                FileUploadedEventPayload.class);


        assertThat(storedPayload).isEqualTo(event);


        assertThat(taskRepository.findAllByInboxEvent_EventId(event.eventId())).hasSize(1);
    }


    private ConsumerRecord<String, FileUploadedEventPayload> createRecord(FileUploadedEventPayload event, long offset) {

        return new ConsumerRecord<>("healthcare.file-uploaded", 0, offset, event.fileId().toString(), event);
    }


    private FileUploadedEventPayload createEvent(UUID eventId, UUID jobId, String jobType) {

        UUID organizationId = UUID.randomUUID();
        UUID fileId = UUID.randomUUID();

        return new FileUploadedEventPayload(eventId, "FILE_UPLOADED", 1, organizationId, fileId, jobId, UUID.randomUUID().toString(), "healthcare-test-bucket", "organizations/" + organizationId + "/files/2026/12/" + fileId + ".xlsx", "sample_test.xlsx", 6191L, "application/vnd.openxmlformats-officedocument" + ".spreadsheetml.sheet", "a".repeat(64), jobType, Instant.now());
    }


    private long countInboxEvents() {

        return jdbcClient.sql("SELECT COUNT(*) FROM inbox_event").query(Long.class).single();
    }


    private long countProcessingTasks() {

        return jdbcClient.sql("SELECT COUNT(*) FROM file_processing_task").query(Long.class).single();
    }
}
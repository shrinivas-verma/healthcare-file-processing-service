package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.config.FileProcessingWorkerIdentity;
import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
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
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Instant;
import java.util.*;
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

    @Autowired
    private FileProcessingTaskClaimService claimService;

    @Autowired
    private FileProcessingWorkerIdentity workerIdentity;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private FileProcessingTaskPersistenceService persistenceService;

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

    private UUID registerPendingTask() {

        FileUploadedEventPayload event =
                createEvent(

                        UUID.randomUUID(),

                        UUID.randomUUID(),

                        "PATIENT_IMPORT"
                );


        registrationService.register(
                createRecord(event, 0L)
        );


        return taskRepository.findByJobId(
                event.jobId()
        ).orElseThrow().getId();
    }


    private FileProcessingTask loadTask(UUID taskId) {

        return taskRepository.findById(taskId)
                .orElseThrow();
    }


    private void expireLease(UUID taskId) {

        jdbcClient.sql("""
                        UPDATE file_processing_task
                        SET locked_until =
                            clock_timestamp() - INTERVAL '10 seconds'
                        WHERE id = :taskId
                        """)

                .param("taskId", taskId)

                .update();
    }

    @Test
    void shouldClaimPendingTasks() {

        UUID firstTaskId = registerPendingTask();

        UUID secondTaskId = registerPendingTask();


        List<ClaimedProcessingTask> claimedTasks = claimService.claimTasks(2);


        assertThat(claimedTasks).hasSize(2);


        assertThat(claimedTasks)
                .extracting(ClaimedProcessingTask::taskId)
                .containsExactlyInAnyOrder(firstTaskId, secondTaskId);


        for (ClaimedProcessingTask claimed : claimedTasks) {

            FileProcessingTask task = loadTask(claimed.taskId());


            assertThat(task.getStatus())

                    .isEqualTo(FileProcessingTaskStatus.PROCESSING);


            assertThat(task.getAttemptCount()).isEqualTo(1);


            assertThat(task.getLockedBy())

                    .isEqualTo(workerIdentity.getWorkerId());


            assertThat(task.getClaimToken())

                    .isNotNull()

                    .isEqualTo(claimed.claimToken());


            assertThat(task.getLockedUntil()).isNotNull();


            assertThat(task.getStartedAt()).isNotNull();


            assertThat(task.getNextAttemptAt()).isNull();
        }


        assertThat(claimedTasks)

                .extracting(ClaimedProcessingTask::claimToken)

                .doesNotHaveDuplicates();
    }

    @Test
    void shouldClaimOnlyAvailableWorkerSlots() {

        registerPendingTask();

        registerPendingTask();

        registerPendingTask();


        List<ClaimedProcessingTask> claimedTasks = claimService.claimTasks(1);


        assertThat(claimedTasks).hasSize(1);


        assertThat(taskRepository.countByStatus(FileProcessingTaskStatus.PROCESSING)).isEqualTo(1);


        assertThat(taskRepository.countByStatus(FileProcessingTaskStatus.PENDING)).isEqualTo(2);
    }

    @Test
    void shouldNotExceedConfiguredClaimBatchSize() {

        registerPendingTask();

        registerPendingTask();

        registerPendingTask();


        List<ClaimedProcessingTask> claimedTasks = claimService.claimTasks(10);


        assertThat(claimedTasks).hasSize(2);


        assertThat(taskRepository.countByStatus(FileProcessingTaskStatus.PENDING)).isEqualTo(1);
    }

    @Test
    void shouldNotClaimTaskWithActiveLease() {

        registerPendingTask();


        List<ClaimedProcessingTask> firstClaim = claimService.claimTasks(1);


        assertThat(firstClaim).hasSize(1);


        List<ClaimedProcessingTask> secondClaim = claimService.claimTasks(1);


        assertThat(secondClaim).isEmpty();


        FileProcessingTask task = loadTask(firstClaim.getFirst().taskId());


        assertThat(task.getAttemptCount()).isEqualTo(1);


        assertThat(task.getClaimToken())
                .isEqualTo(firstClaim.getFirst().claimToken());
    }

    @Test
    void shouldReclaimExpiredProcessingTask() {

        UUID taskId = registerPendingTask();


        ClaimedProcessingTask firstClaim = claimService.claimTasks(1).getFirst();


        Instant originalStartedAt = loadTask(taskId).getStartedAt();


        expireLease(taskId);


        ClaimedProcessingTask secondClaim = claimService.claimTasks(1).getFirst();


        assertThat(secondClaim.taskId()).isEqualTo(firstClaim.taskId());


        assertThat(secondClaim.claimToken()).isNotEqualTo(firstClaim.claimToken());


        assertThat(secondClaim.attemptCount()).isEqualTo(2);


        FileProcessingTask task = loadTask(taskId);


        assertThat(task.getStatus())
                .isEqualTo(FileProcessingTaskStatus.PROCESSING);


        assertThat(task.getAttemptCount()).isEqualTo(2);


        assertThat(task.getStartedAt()).isEqualTo(originalStartedAt);


        assertThat(task.getClaimToken())
                .isEqualTo(secondClaim.claimToken());
    }

    @Test
    void shouldRejectRenewalUsingStaleClaimToken() {
        UUID taskId = registerPendingTask();
        ClaimedProcessingTask firstClaim = claimService.claimTasks(1).getFirst();
        expireLease(taskId);
        ClaimedProcessingTask secondClaim = claimService.claimTasks(1).getFirst();
        Instant leaseBeforeStaleRenewal = loadTask(taskId).getLockedUntil();

        LeaseRenewalResult renewal = claimService.renewLease(taskId, firstClaim.claimToken());

        assertThat(renewal.renewed()).isFalse();
        assertThat(renewal.databaseTime()).isNotNull();
        assertThat(renewal.lockedUntil()).isNull();

        FileProcessingTask task = loadTask(taskId);
        assertThat(task.getClaimToken()).isEqualTo(secondClaim.claimToken());
        assertThat(task.getLockedUntil()).isEqualTo(leaseBeforeStaleRenewal);
    }

    @Test
    void shouldRenewActiveLease() {
        UUID taskId = registerPendingTask();
        ClaimedProcessingTask claim = claimService.claimTasks(1).getFirst();

        jdbcClient.sql("""
                    UPDATE file_processing_task
                    SET locked_until = clock_timestamp() + INTERVAL '30 seconds'
                    WHERE id = :taskId
                    """)
                .param("taskId", taskId)
                .update();

        Instant previousLease = loadTask(taskId).getLockedUntil();

        LeaseRenewalResult renewal = claimService.renewLease(taskId, claim.claimToken());

        assertThat(renewal.renewed()).isTrue();
        assertThat(renewal.databaseTime()).isNotNull();
        assertThat(renewal.lockedUntil()).isAfter(previousLease);

        FileProcessingTask task = loadTask(taskId);
        assertThat(task.getLockedUntil()).isEqualTo(renewal.lockedUntil());
        assertThat(task.getClaimToken()).isEqualTo(claim.claimToken());
        assertThat(task.getAttemptCount()).isEqualTo(1);
        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.PROCESSING);
    }

    @Test
    void shouldRejectExpiredLeaseEvenBeforeReclaim() {
        UUID taskId = registerPendingTask();
        ClaimedProcessingTask claim = claimService.claimTasks(1).getFirst();
        expireLease(taskId);

        LeaseRenewalResult renewal = claimService.renewLease(taskId, claim.claimToken());

        assertThat(renewal.renewed()).isFalse();
        assertThat(renewal.databaseTime()).isNotNull();
        assertThat(renewal.lockedUntil()).isNull();

        FileProcessingTask task = loadTask(taskId);
        assertThat(task.getClaimToken()).isEqualTo(claim.claimToken());
        assertThat(task.getAttemptCount()).isEqualTo(1);
    }

    @Test
    void shouldFailExpiredTaskWithExhaustedAttempts() {

        UUID taskId = registerPendingTask();


        claimService.claimTasks(1);


        // Simulate a crash during the final allowed attempt.

        jdbcClient.sql("""
                        UPDATE file_processing_task
                        SET
                            attempt_count = max_attempts,
                            locked_until =
                                clock_timestamp() - INTERVAL '10 seconds'
                        WHERE id = :taskId
                        """)

                .param("taskId", taskId)

                .update();


        // It must not be eligible for another claim.

        assertThat(claimService.claimTasks(1)).isEmpty();


        int recovered = claimService.recoverExpiredExhaustedTasks(10);


        assertThat(recovered).isEqualTo(1);


        FileProcessingTask task = loadTask(taskId);


        assertThat(task.getStatus())

                .isEqualTo(FileProcessingTaskStatus.FAILED);


        assertThat(task.getAttemptCount())

                .isEqualTo(task.getMaxAttempts());


        assertThat(task.getErrorCode())

                .isEqualTo("LEASE_EXPIRED_MAX_ATTEMPTS");


        assertThat(task.getCompletedAt()).isNotNull();


        assertThat(task.getLockedBy()).isNull();


        assertThat(task.getLockedUntil()).isNull();


        assertThat(task.getClaimToken()).isNull();


        assertThat(claimService.recoverExpiredExhaustedTasks(10)).isZero();
    }

    @Test
    void shouldNotFailFinalAttemptWithActiveLease() {

        UUID taskId = registerPendingTask();


        claimService.claimTasks(1);


        jdbcClient.sql("""
                        UPDATE file_processing_task
                        SET attempt_count = max_attempts
                        WHERE id = :taskId
                        """)

                .param("taskId", taskId)

                .update();


        int recovered = claimService.recoverExpiredExhaustedTasks(10);


        assertThat(recovered).isZero();


        assertThat(loadTask(taskId).getStatus())

                .isEqualTo(FileProcessingTaskStatus.PROCESSING);
    }

    @Test
    void shouldNotClaimRetryTaskBeforeNextAttemptTime() {

        UUID taskId = registerPendingTask();


        jdbcClient.sql("""
                        UPDATE file_processing_task
                        SET
                            status = 'RETRYING',
                            attempt_count = 1,
                            next_attempt_at =
                                clock_timestamp() + INTERVAL '1 hour'
                        WHERE id = :taskId
                        """)

                .param("taskId", taskId)

                .update();


        assertThat(claimService.claimTasks(1)).isEmpty();


        jdbcClient.sql("""
                        UPDATE file_processing_task
                        SET next_attempt_at =
                            clock_timestamp() - INTERVAL '10 seconds'
                        WHERE id = :taskId
                        """)

                .param("taskId", taskId)

                .update();


        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();


        assertThat(claimed.taskId()).isEqualTo(taskId);


        assertThat(claimed.attemptCount()).isEqualTo(2);
    }

    @Test
    void shouldClaimDifferentTasksConcurrently() throws Exception {

        // 1. Create four pending tasks.

        Set<UUID> expectedTaskIds = new HashSet<>();

        for (int i = 0; i < 4; i++) {

            expectedTaskIds.add(registerPendingTask());
        }


        // 2. Create two worker threads.

        ExecutorService executor = Executors.newFixedThreadPool(2);


        CountDownLatch readyLatch = new CountDownLatch(2);


        CountDownLatch startLatch = new CountDownLatch(1);


        try {

            // 3. Submit first claiming operation.

            Future<List<ClaimedProcessingTask>> firstFuture = executor.submit(() -> {

                readyLatch.countDown();

                startLatch.await();

                return claimService.claimTasks(2);
            });


            // 4. Submit second claiming operation.

            Future<List<ClaimedProcessingTask>> secondFuture = executor.submit(() -> {

                readyLatch.countDown();

                startLatch.await();

                return claimService.claimTasks(2);
            });


            // 5. Wait until both threads are ready.

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();


            // 6. Release both threads.

            startLatch.countDown();


            // 7. Retrieve both results.

            List<ClaimedProcessingTask> firstClaim = firstFuture.get(20, TimeUnit.SECONDS);


            List<ClaimedProcessingTask> secondClaim = secondFuture.get(20, TimeUnit.SECONDS);


            assertThat(firstClaim).hasSize(2);


            assertThat(secondClaim).hasSize(2);


            // 8. Combine the claimed task IDs.

            List<UUID> allClaimedIds = new ArrayList<>();


            for (ClaimedProcessingTask task : firstClaim) {

                allClaimedIds.add(task.taskId());
            }


            for (ClaimedProcessingTask task : secondClaim) {

                allClaimedIds.add(task.taskId());
            }


            // 9. Verify that no task was claimed twice.

            assertThat(allClaimedIds)

                    .hasSize(4)

                    .doesNotHaveDuplicates()

                    .containsExactlyInAnyOrderElementsOf(expectedTaskIds);


            // 10. Verify persisted database state.

            assertThat(taskRepository.countByStatus(FileProcessingTaskStatus.PROCESSING)).isEqualTo(4);


            assertThat(taskRepository.countByStatus(FileProcessingTaskStatus.PENDING)).isZero();


            for (UUID taskId : expectedTaskIds) {

                assertThat(loadTask(taskId).getAttemptCount()).isEqualTo(1);
            }


        } finally {

            executor.shutdownNow();
        }
    }

    @Test
    void shouldSkipTaskLockedByAnotherTransaction() {

        UUID lockedTaskId = registerPendingTask();

        UUID availableTaskId = registerPendingTask();


        ExecutorService executor = Executors.newSingleThreadExecutor();


        try {

            transactionTemplate.executeWithoutResult(transactionStatus -> {

                // 1. Acquire a row lock in the JUnit thread.

                taskRepository.findByIdForUpdate(lockedTaskId).orElseThrow();


                // 2. Keep this transaction open while
                //    another thread claims tasks.

                Future<List<ClaimedProcessingTask>> future = executor.submit(() -> claimService.claimTasks(2));


                try {

                    // 3. Other thread must finish without
                    //    waiting for our locked row.

                    List<ClaimedProcessingTask> claimed = future.get(10, TimeUnit.SECONDS);


                    // 4. It must claim only the unlocked task.

                    assertThat(claimed).hasSize(1);


                    assertThat(claimed.getFirst().taskId())

                            .isEqualTo(availableTaskId);


                } catch (Exception exception) {

                    throw new AssertionError("Claim operation did not finish " + "while another task was locked", exception);
                }
            });


            // 5. The original transaction has now committed.
            //    Its row lock has been released.

            List<ClaimedProcessingTask> remaining = claimService.claimTasks(2);


            assertThat(remaining).hasSize(1);


            assertThat(remaining.getFirst().taskId())

                    .isEqualTo(lockedTaskId);


        } finally {

            executor.shutdownNow();
        }
    }

    @Test
    void shouldCompleteTaskWithActiveOwnership() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        boolean completed = persistenceService.markCompleted(taskId, claimed.claimToken());

        assertThat(completed).isTrue();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.COMPLETED);

        assertThat(task.getCompletedAt()).isNotNull();

        assertThat(task.getClaimToken()).isNull();

        assertThat(task.getLockedBy()).isNull();

        assertThat(task.getLockedUntil()).isNull();

        assertThat(task.getNextAttemptAt()).isNull();

        assertThat(task.getAttemptCount()).isEqualTo(1);

        assertThat(claimService.claimTasks(1)).isEmpty();
    }

    @Test
    void shouldRejectCompletionUsingStaleClaimToken() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask firstClaim = claimService.claimTasks(1).getFirst();

        expireLease(taskId);

        ClaimedProcessingTask secondClaim = claimService.claimTasks(1).getFirst();

        boolean completed = persistenceService.markCompleted(taskId, firstClaim.claimToken());

        assertThat(completed).isFalse();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.PROCESSING);

        assertThat(task.getClaimToken()).isEqualTo(secondClaim.claimToken());

        assertThat(task.getAttemptCount()).isEqualTo(2);
    }

    @Test
    void shouldRejectCompletionAfterLeaseExpiration() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        expireLease(taskId);

        boolean completed = persistenceService.markCompleted(taskId, claimed.claimToken());

        assertThat(completed).isFalse();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.PROCESSING);

        assertThat(task.getClaimToken()).isEqualTo(claimed.claimToken());

        assertThat(task.getCompletedAt()).isNull();
    }

    @Test
    void shouldScheduleRetryAfterRetryableFailure() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        Instant beforeFailure = Instant.ofEpochMilli(taskRepository.getDatabaseTimeMillis());

        boolean updated = persistenceService.markRetryableFailure(taskId, claimed.claimToken(), "S3_TIMEOUT", "Temporary S3 connection failure");

        assertThat(updated).isTrue();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.RETRYING);

        assertThat(task.getAttemptCount()).isEqualTo(1);

        assertThat(task.getNextAttemptAt()).isAfterOrEqualTo(beforeFailure.plusSeconds(5));

        assertThat(task.getErrorCode()).isEqualTo("S3_TIMEOUT");

        assertThat(task.getCompletedAt()).isNull();

        assertThat(task.getClaimToken()).isNull();

        assertThat(task.getLockedBy()).isNull();

        assertThat(task.getLockedUntil()).isNull();
    }

    @Test
    void shouldFailTaskWhenAttemptsAreExhausted() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        jdbcClient.sql("""
                UPDATE file_processing_task
                SET attempt_count = max_attempts
                WHERE id = :taskId
                """).param("taskId", taskId).update();

        boolean updated = persistenceService.markRetryableFailure(taskId, claimed.claimToken(), "S3_TIMEOUT", "Temporary S3 connection failure");

        assertThat(updated).isTrue();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.FAILED);

        assertThat(task.getAttemptCount()).isEqualTo(task.getMaxAttempts());

        assertThat(task.getCompletedAt()).isNotNull();

        assertThat(task.getNextAttemptAt()).isNull();

        assertThat(task.getClaimToken()).isNull();

        assertThat(claimService.claimTasks(1)).isEmpty();
    }

    @Test
    void shouldFailImmediatelyOnPermanentFailure() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        boolean updated = persistenceService.markPermanentFailure(taskId, claimed.claimToken(), "INVALID_FILE_STRUCTURE", "Required columns are missing");

        assertThat(updated).isTrue();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.FAILED);

        assertThat(task.getAttemptCount()).isEqualTo(1);

        assertThat(task.getCompletedAt()).isNotNull();

        assertThat(task.getNextAttemptAt()).isNull();

        assertThat(task.getClaimToken()).isNull();
    }

    @Test
    void shouldRestoreAttemptWhenSubmissionIsRejected() {

        UUID taskId = registerPendingTask();

        ClaimedProcessingTask claimed = claimService.claimTasks(1).getFirst();

        boolean released = persistenceService.releaseUnsubmittedClaim(taskId, claimed.claimToken());

        assertThat(released).isTrue();

        FileProcessingTask task = loadTask(taskId);

        assertThat(task.getStatus()).isEqualTo(FileProcessingTaskStatus.PENDING);

        assertThat(task.getAttemptCount()).isZero();

        assertThat(task.getClaimToken()).isNull();

        assertThat(task.getLockedBy()).isNull();

        assertThat(task.getLockedUntil()).isNull();

        assertThat(task.getStartedAt()).isNull();

        assertThat(task.getNextAttemptAt()).isNotNull();
    }

}
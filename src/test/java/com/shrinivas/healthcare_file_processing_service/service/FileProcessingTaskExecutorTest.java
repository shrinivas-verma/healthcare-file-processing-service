package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import com.shrinivas.healthcare_file_processing_service.exception.PermanentProcessingException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class FileProcessingTaskExecutorTest {

    private FileProcessingTaskClaimService claimService;

    private FileProcessingTaskPersistenceService persistenceService;

    private FileProcessingLeaseService leaseService;

    private FileProcessingTaskHandler handler;

    private ThreadPoolTaskExecutor workerExecutor;

    private FileProcessingTaskExecutor taskExecutor;

    private ClaimedProcessingTask task;

//    private ScheduledFuture<?> heartbeat;

    private FileProcessingLeaseService.LeaseHeartbeat heartbeat;


    @BeforeEach
    void setUp() {

        claimService = mock(FileProcessingTaskClaimService.class);

        persistenceService = mock(FileProcessingTaskPersistenceService.class);

        leaseService = mock(FileProcessingLeaseService.class);

        handler = mock(FileProcessingTaskHandler.class);

        workerExecutor = mock(ThreadPoolTaskExecutor.class);

        heartbeat = mock(FileProcessingLeaseService.LeaseHeartbeat.class);

        taskExecutor = new FileProcessingTaskExecutor(claimService, persistenceService, leaseService, handler, workerExecutor, 1);

        task = new ClaimedProcessingTask(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT", "worker-test", UUID.randomUUID(), 1, 5, Instant.now().plusSeconds(120));

        when(claimService.claimTasks(1)).thenReturn(List.of(task));

        Instant dbNow = Instant.now();
        when(claimService.renewLease(task.taskId(), task.claimToken()))
                .thenReturn(LeaseRenewalResult.renewed(dbNow, dbNow.plusSeconds(120)));
        doReturn(heartbeat).when(leaseService).startHeartbeat(any(TaskExecutionContext.class));

        doReturn(heartbeat).when(leaseService).startHeartbeat(any(TaskExecutionContext.class));
    }


    @Test
    void shouldCompleteSuccessfullyProcessedTask() throws Exception {

        when(persistenceService.markCompleted(task.taskId(), task.claimToken())).thenReturn(true);

        Runnable worker = dispatchAndCaptureWorker();

        assertThat(taskExecutor.getAvailableWorkerSlots()).isZero();

        worker.run();

        verify(handler).process(any(TaskExecutionContext.class));

        verify(persistenceService).markCompleted(task.taskId(), task.claimToken());

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldNotClaimWhenNoWorkerSlotIsAvailable() {

        Runnable worker = dispatchAndCaptureWorker();

        taskExecutor.dispatchAvailableTasks();

        verify(claimService, times(1)).claimTasks(1);

        worker.run();

        assertWorkerReleased();
    }


    @Test
    void shouldReleaseUnusedSlotsWhenNoTasksExist() {

        when(claimService.claimTasks(1)).thenReturn(List.of());

        taskExecutor.dispatchAvailableTasks();

        verifyNoInteractions(workerExecutor);

        assertWorkerReleased();
    }


    @Test
    void shouldReleaseSlotsWhenClaimingFails() {

        when(claimService.claimTasks(1)).thenThrow(new RuntimeException("Database unavailable"));

        assertThatThrownBy(taskExecutor::dispatchAvailableTasks).isInstanceOf(RuntimeException.class);

        verifyNoInteractions(workerExecutor);

        assertWorkerReleased();
    }


    @Test
    void shouldReleaseClaimWhenSubmissionIsRejected() {

        doThrow(new TaskRejectedException("Worker unavailable")).when(workerExecutor).execute(any(Runnable.class));

        when(persistenceService.releaseUnsubmittedClaim(task.taskId(), task.claimToken())).thenReturn(true);

        taskExecutor.dispatchAvailableTasks();

        verify(persistenceService).releaseUnsubmittedClaim(task.taskId(), task.claimToken());

        verifyNoInteractions(handler);

        verifyNoInteractions(leaseService);

        assertWorkerReleased();
    }


    @Test
    void shouldNotProcessTaskWhenInitialRenewalFails() throws Exception {
        when(claimService.renewLease(task.taskId(), task.claimToken()))
                .thenReturn(LeaseRenewalResult.rejected(Instant.now()));

        Runnable worker = dispatchAndCaptureWorker();
        worker.run();

        verifyNoInteractions(handler);
        verifyNoInteractions(persistenceService);
        verify(leaseService, never()).startHeartbeat(any(TaskExecutionContext.class));
        assertWorkerReleased();
    }


    @Test
    void shouldRecordRetryableFailure() throws Exception {

        doThrow(new IOException("Temporary failure")).when(handler).process(any(TaskExecutionContext.class));

        when(persistenceService.markRetryableFailure(eq(task.taskId()), eq(task.claimToken()), anyString(), anyString())).thenReturn(true);

        Runnable worker = dispatchAndCaptureWorker();

        worker.run();

        verify(persistenceService).markRetryableFailure(eq(task.taskId()), eq(task.claimToken()), eq("PROCESSING_ERROR"), anyString());

        verify(persistenceService, never()).markCompleted(any(UUID.class), any(UUID.class));

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldRecordPermanentFailure() throws Exception {

        doThrow(new PermanentProcessingException("INVALID_EXCEL", "Required columns are missing")).when(handler).process(any(TaskExecutionContext.class));

        Runnable worker = dispatchAndCaptureWorker();

        worker.run();

        verify(persistenceService).markPermanentFailure(eq(task.taskId()), eq(task.claimToken()), eq("INVALID_EXCEL"), anyString());

        verify(persistenceService, never()).markRetryableFailure(any(UUID.class), any(UUID.class), anyString(), anyString());

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldNotUpdateTaskAfterOwnershipLoss() throws Exception {

        doThrow(new LostTaskOwnershipException("Ownership lost")).when(handler).process(any(TaskExecutionContext.class));

        Runnable worker = dispatchAndCaptureWorker();

        worker.run();

        verifyNoInteractions(persistenceService);

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldNotCompleteWhenHeartbeatMarksOwnershipLost() throws Exception {

        doAnswer(invocation -> {

            TaskExecutionContext context = invocation.getArgument(0);

            context.markOwnershipLost();

            return null;

        }).when(handler).process(any(TaskExecutionContext.class));

        Runnable worker = dispatchAndCaptureWorker();

        worker.run();

        verifyNoInteractions(persistenceService);

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldNotTreatCompletionFailureAsProcessingFailure() {

        when(persistenceService.markCompleted(task.taskId(), task.claimToken())).thenThrow(new RuntimeException("Database unavailable"));

        Runnable worker = dispatchAndCaptureWorker();

        worker.run();

        verify(persistenceService).markCompleted(task.taskId(), task.claimToken());

        verifyNoMoreInteractions(persistenceService);

        verify(leaseService).stopHeartbeat(heartbeat);

        assertWorkerReleased();
    }


    @Test
    void shouldReleaseWorkerWhenHeartbeatCleanupFails() {

        doThrow(new RuntimeException("Cleanup failed")).when(leaseService).stopHeartbeat(heartbeat);

        Runnable worker = dispatchAndCaptureWorker();

        assertThatThrownBy(worker::run).isInstanceOf(RuntimeException.class);

        assertWorkerReleased();
    }

    @Test
    void shouldUpdateConfirmedLeaseFromInitialRenewalBeforeProcessing() throws Exception {
        Instant dbNow = Instant.parse("2027-01-01T10:00:00Z");
        Instant renewedUntil = dbNow.plusSeconds(120);

        when(claimService.renewLease(task.taskId(), task.claimToken()))
                .thenReturn(LeaseRenewalResult.renewed(dbNow, renewedUntil));
        when(persistenceService.markCompleted(task.taskId(), task.claimToken())).thenReturn(true);

        Runnable worker = dispatchAndCaptureWorker();
        worker.run();

        ArgumentCaptor<TaskExecutionContext> contextCaptor = ArgumentCaptor.forClass(TaskExecutionContext.class);
        verify(handler).process(contextCaptor.capture());
        assertThat(contextCaptor.getValue().getLastConfirmedLockedUntil()).isEqualTo(renewedUntil);
    }


    private Runnable dispatchAndCaptureWorker() {

        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);

        taskExecutor.dispatchAvailableTasks();

        verify(workerExecutor).execute(captor.capture());

        return captor.getValue();
    }


    private void assertWorkerReleased() {

        assertThat(taskExecutor.getAvailableWorkerSlots()).isEqualTo(1);

        assertThat(taskExecutor.getActiveExecutionCount()).isZero();
    }
}

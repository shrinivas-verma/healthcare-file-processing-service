package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import com.shrinivas.healthcare_file_processing_service.service.FileProcessingLeaseService.LeaseHeartbeat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.CannotCreateTransactionException;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class FileProcessingLeaseServiceTest {

    private FileProcessingTaskClaimService claimService;
    private ThreadPoolTaskScheduler scheduler;
    private FileProcessingLeaseService leaseService;
    private ScheduledFuture<?> scheduledFuture;
    private ClaimedProcessingTask task;
    private AtomicLong fakeNanoClock;
    private Instant dbStart;
    private TaskExecutionContext context;


    @BeforeEach
    void setUp() {
        claimService = mock(FileProcessingTaskClaimService.class);
        scheduler = mock(ThreadPoolTaskScheduler.class);
        scheduledFuture = mock(ScheduledFuture.class);

        leaseService = new FileProcessingLeaseService(claimService, scheduler, 120, 30, 5, 30);

        dbStart = Instant.parse("2027-01-01T10:00:00Z");
        task = new ClaimedProcessingTask(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT", "worker-test", UUID.randomUUID(), 1, 5, dbStart.plusSeconds(120));

        fakeNanoClock = new AtomicLong(0L);
        context = new TaskExecutionContext(task, fakeNanoClock::get);
        context.updateConfirmedLease(LeaseRenewalResult.renewed(dbStart, dbStart.plusSeconds(120)));

        doReturn(scheduledFuture).when(scheduler).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldScheduleFirstHeartbeatWithNormalInterval() {
        Instant before = Instant.now();

        LeaseHeartbeat heartbeat = leaseService.startHeartbeat(context);

        Instant after = Instant.now();
        ArgumentCaptor<Instant> timeCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(scheduler).schedule(any(Runnable.class), timeCaptor.capture());

        assertThat(heartbeat).isNotNull();
        assertThat(timeCaptor.getValue()).isAfterOrEqualTo(before.plusSeconds(30)).isBeforeOrEqualTo(after.plusSeconds(30).plusMillis(200));
    }


    @Test
    void shouldUpdateConfirmedLeaseAndRescheduleNormalIntervalOnSuccess() {
        Instant renewedDbTime = dbStart.plusSeconds(30);
        Instant renewedLockedUntil = renewedDbTime.plusSeconds(120);

        when(claimService.renewLease(task.taskId(), task.claimToken())).thenReturn(LeaseRenewalResult.renewed(renewedDbTime, renewedLockedUntil));

        fakeNanoClock.set(Duration.ofSeconds(30).toNanos());
        Runnable heartbeatTask = captureScheduledTask(1);

        Instant before = Instant.now();
        heartbeatTask.run();
        Instant after = Instant.now();

        assertThat(context.isOwnershipLost()).isFalse();
        assertThat(context.getLastConfirmedLockedUntil()).isEqualTo(renewedLockedUntil);

        ArgumentCaptor<Instant> timeCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(scheduler, times(2)).schedule(any(Runnable.class), timeCaptor.capture());
        assertThat(timeCaptor.getAllValues().get(1)).isAfterOrEqualTo(before.plusSeconds(30)).isBeforeOrEqualTo(after.plusSeconds(30).plusMillis(200));
    }


    @Test
    void shouldMarkOwnershipLostAndStopWhenRenewalIsRejected() {
        when(claimService.renewLease(task.taskId(), task.claimToken())).thenReturn(LeaseRenewalResult.rejected(dbStart.plusSeconds(30)));

        Runnable heartbeatTask = captureScheduledTask(1);
        heartbeatTask.run();

        assertThat(context.isOwnershipLost()).isTrue();
        assertThatThrownBy(context::ensureOwnership).isInstanceOf(LostTaskOwnershipException.class);
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldRetryWithShortIntervalOnTransientFailureWhenSafeTimeRemains() {
        when(claimService.renewLease(task.taskId(), task.claimToken())).thenThrow(new CannotCreateTransactionException("Pool timeout"));

        fakeNanoClock.set(Duration.ofSeconds(30).toNanos()); // 60s left before safety margin
        Runnable heartbeatTask = captureScheduledTask(1);

        Instant before = Instant.now();
        heartbeatTask.run();
        Instant after = Instant.now();

        assertThat(context.isOwnershipLost()).isFalse();

        ArgumentCaptor<Instant> timeCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(scheduler, times(2)).schedule(any(Runnable.class), timeCaptor.capture());
        assertThat(timeCaptor.getAllValues().get(1)).isAfterOrEqualTo(before.plusSeconds(5)).isBeforeOrEqualTo(after.plusSeconds(5).plusMillis(200));
    }


    @Test
    void shouldRecoverAndReturnToNormalIntervalAfterTransientFailure() {
        Instant recoveredDbTime = dbStart.plusSeconds(35);
        Instant recoveredLockedUntil = recoveredDbTime.plusSeconds(120);

        when(claimService.renewLease(task.taskId(), task.claimToken())).thenThrow(new TransientDataAccessResourceException("Temporary network blip")).thenReturn(LeaseRenewalResult.renewed(recoveredDbTime, recoveredLockedUntil));

        fakeNanoClock.set(Duration.ofSeconds(30).toNanos());
        Runnable firstAttempt = captureScheduledTask(1);
        firstAttempt.run();

        assertThat(context.isOwnershipLost()).isFalse();

        fakeNanoClock.set(Duration.ofSeconds(35).toNanos());
        Runnable retryAttempt = captureLatestScheduledTask(2);

        Instant before = Instant.now();
        retryAttempt.run();
        Instant after = Instant.now();

        assertThat(context.isOwnershipLost()).isFalse();
        assertThat(context.getLastConfirmedLockedUntil()).isEqualTo(recoveredLockedUntil);

        ArgumentCaptor<Instant> timeCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(scheduler, times(3)).schedule(any(Runnable.class), timeCaptor.capture());
        assertThat(timeCaptor.getAllValues().get(2)).isAfterOrEqualTo(before.plusSeconds(30)).isBeforeOrEqualTo(after.plusSeconds(30).plusMillis(200));
    }


    @Test
    void shouldMarkOwnershipLostWhenTransientFailureHasInsufficientSafeTimeForRetry() {
        when(claimService.renewLease(task.taskId(), task.claimToken())).thenThrow(new DataAccessResourceFailureException("Database unavailable"));

        // 85s elapsed out of 90s safe window (120s lease - 30s margin) -> 5s left == retryInterval
        fakeNanoClock.set(Duration.ofSeconds(85).toNanos());
        Runnable heartbeatTask = captureScheduledTask(1);
        heartbeatTask.run();

        assertThat(context.isOwnershipLost()).isTrue();
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldMarkOwnershipLostBeforeCallingDbWhenSafeWindowAlreadyElapsed() {
        // 90s elapsed -> safe window already exhausted (e.g., long GC pause)
        fakeNanoClock.set(Duration.ofSeconds(90).toNanos());
        Runnable heartbeatTask = captureScheduledTask(1);
        heartbeatTask.run();

        assertThat(context.isOwnershipLost()).isTrue();
        verifyNoInteractions(claimService);
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldMarkOwnershipLostImmediatelyOnNonTransientException() {
        when(claimService.renewLease(task.taskId(), task.claimToken())).thenThrow(new IllegalArgumentException("Unexpected bug"));

        fakeNanoClock.set(Duration.ofSeconds(30).toNanos());
        Runnable heartbeatTask = captureScheduledTask(1);
        heartbeatTask.run();

        assertThat(context.isOwnershipLost()).isTrue();
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldNotRenewAfterOwnershipIsLost() {
        Runnable heartbeatTask = captureScheduledTask(1);
        context.markOwnershipLost();

        heartbeatTask.run();

        verifyNoInteractions(claimService);
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldMarkOwnershipLostWhenReschedulingIsRejected() {
        when(claimService.renewLease(task.taskId(), task.claimToken())).thenReturn(LeaseRenewalResult.renewed(dbStart.plusSeconds(30), dbStart.plusSeconds(150)));

        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        leaseService.startHeartbeat(context);
        verify(scheduler).schedule(captor.capture(), any(Instant.class));

        doThrow(new TaskRejectedException("Scheduler shutting down")).when(scheduler).schedule(any(Runnable.class), any(Instant.class));

        captor.getValue().run();

        assertThat(context.isOwnershipLost()).isTrue();
    }


    @Test
    void shouldCancelHeartbeatAndPreventReschedulingWhileRenewalIsInFlight() {
        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        LeaseHeartbeat heartbeat = leaseService.startHeartbeat(context);
        verify(scheduler).schedule(captor.capture(), any(Instant.class));

        doAnswer(invocation -> {
            leaseService.stopHeartbeat(heartbeat);
            return LeaseRenewalResult.renewed(dbStart.plusSeconds(30), dbStart.plusSeconds(150));
        }).when(claimService).renewLease(task.taskId(), task.claimToken());

        captor.getValue().run();

        verify(scheduledFuture).cancel(false);
        verify(scheduler, times(1)).schedule(any(Runnable.class), any(Instant.class));
    }


    @Test
    void shouldHandleNullHeartbeatDuringCleanup() {
        leaseService.stopHeartbeat(null);
        verifyNoInteractions(scheduler);
    }


    private Runnable captureScheduledTask(int expectedScheduleCalls) {
        leaseService.startHeartbeat(context);
        return captureLatestScheduledTask(expectedScheduleCalls);
    }


    private Runnable captureLatestScheduledTask(int expectedScheduleCalls) {
        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        verify(scheduler, times(expectedScheduleCalls)).schedule(captor.capture(), any(Instant.class));
        return captor.getAllValues().get(expectedScheduleCalls - 1);
    }
}

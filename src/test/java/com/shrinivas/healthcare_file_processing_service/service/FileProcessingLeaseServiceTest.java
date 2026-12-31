package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import static org.junit.jupiter.api.Assertions.assertSame;

class FileProcessingLeaseServiceTest {

    private FileProcessingTaskClaimService claimService;

    private ThreadPoolTaskScheduler scheduler;

    private FileProcessingLeaseService leaseService;

    private ScheduledFuture<?> scheduledFuture;

    private ClaimedProcessingTask task;

    private TaskExecutionContext context;


    @BeforeEach
    void setUp() {

        claimService = mock(FileProcessingTaskClaimService.class);

        scheduler = mock(ThreadPoolTaskScheduler.class);

        scheduledFuture = mock(ScheduledFuture.class);

        leaseService = new FileProcessingLeaseService(claimService, scheduler, 30);

        task = new ClaimedProcessingTask(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "PATIENT_IMPORT", "worker-test", UUID.randomUUID(), 1, 5, Instant.now().plusSeconds(120));

        context = new TaskExecutionContext(task);

        doReturn(scheduledFuture).when(scheduler).scheduleWithFixedDelay(any(Runnable.class), any(Instant.class), eq(Duration.ofSeconds(30)));
    }


    @Test
    void shouldRegisterHeartbeat() {

        ScheduledFuture<?> heartbeat = leaseService.startHeartbeat(context);

//        assertThat(heartbeat).isSameAs(scheduledFuture);
        assertSame(scheduledFuture, heartbeat);

        verify(scheduler).scheduleWithFixedDelay(any(Runnable.class), any(Instant.class), eq(Duration.ofSeconds(30)));
    }


    @Test
    void shouldMaintainOwnershipWhenRenewalSucceeds() {

        when(claimService.renewLease(task.taskId(), task.claimToken())).thenReturn(true);

        Runnable heartbeat = captureHeartbeat();

        heartbeat.run();

        assertThat(context.isOwnershipLost()).isFalse();

        verify(claimService).renewLease(task.taskId(), task.claimToken());
    }


    @Test
    void shouldMarkOwnershipLostWhenRenewalIsRejected() {

        when(claimService.renewLease(task.taskId(), task.claimToken())).thenReturn(false);

        Runnable heartbeat = captureHeartbeat();

        heartbeat.run();

        assertThat(context.isOwnershipLost()).isTrue();

        assertThatThrownBy(context::ensureOwnership).isInstanceOf(LostTaskOwnershipException.class);
    }


    @Test
    void shouldMarkOwnershipLostWhenRenewalThrowsException() {

        when(claimService.renewLease(task.taskId(), task.claimToken())).thenThrow(new RuntimeException("Database unavailable"));

        Runnable heartbeat = captureHeartbeat();

        heartbeat.run();

        assertThat(context.isOwnershipLost()).isTrue();
    }


    @Test
    void shouldNotRenewAfterOwnershipIsLost() {

        Runnable heartbeat = captureHeartbeat();

        context.markOwnershipLost();

        heartbeat.run();

        verifyNoInteractions(claimService);
    }


    @Test
    void shouldCancelHeartbeatWithoutInterruptingThread() {

        ScheduledFuture<?> heartbeat = leaseService.startHeartbeat(context);

        leaseService.stopHeartbeat(heartbeat);

        verify(scheduledFuture).cancel(false);
    }


    @Test
    void shouldHandleNullHeartbeatDuringCleanup() {

        leaseService.stopHeartbeat(null);

        verifyNoInteractions(scheduler);
    }


    private Runnable captureHeartbeat() {

        ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);

        leaseService.startHeartbeat(context);

        verify(scheduler).scheduleWithFixedDelay(captor.capture(), any(Instant.class), eq(Duration.ofSeconds(30)));

        return captor.getValue();
    }
}

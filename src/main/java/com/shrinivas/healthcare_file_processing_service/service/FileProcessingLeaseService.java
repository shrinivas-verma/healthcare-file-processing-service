package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.TransactionTimedOutException;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class FileProcessingLeaseService {

    private static final Logger log = LoggerFactory.getLogger(FileProcessingLeaseService.class);

    private final FileProcessingTaskClaimService claimService;
    private final ThreadPoolTaskScheduler leaseScheduler;
    private final Duration heartbeatInterval;
    private final Duration retryInterval;
    private final Duration safetyMargin;


    public FileProcessingLeaseService(
            FileProcessingTaskClaimService claimService,
            @Qualifier("fileProcessingLeaseScheduler") ThreadPoolTaskScheduler leaseScheduler,
            @Value("${app.processing.worker.lease-duration-seconds:120}") long leaseDurationSeconds,
            @Value("${app.processing.worker.lease-renewal-interval-seconds:30}") long heartbeatIntervalSeconds,
            @Value("${app.processing.worker.lease-renewal-retry-interval-seconds:5}") long retryIntervalSeconds,
            @Value("${app.processing.worker.lease-safety-margin-seconds:30}") long safetyMarginSeconds
    ) {
        if (leaseDurationSeconds <= 0) {
            throw new IllegalArgumentException("Lease duration must be positive");
        }
        if (heartbeatIntervalSeconds <= 0 || heartbeatIntervalSeconds >= leaseDurationSeconds) {
            throw new IllegalArgumentException("Heartbeat interval must be positive and smaller than lease duration");
        }
        if (retryIntervalSeconds <= 0 || retryIntervalSeconds > heartbeatIntervalSeconds) {
            throw new IllegalArgumentException("Retry interval must be positive and not greater than heartbeat interval");
        }
        if (safetyMarginSeconds <= 0 || safetyMarginSeconds >= leaseDurationSeconds) {
            throw new IllegalArgumentException("Safety margin must be positive and smaller than lease duration");
        }
        if (heartbeatIntervalSeconds + safetyMarginSeconds >= leaseDurationSeconds) {
            throw new IllegalArgumentException("Heartbeat interval plus safety margin must be smaller than lease duration");
        }

        this.claimService = claimService;
        this.leaseScheduler = leaseScheduler;
        this.heartbeatInterval = Duration.ofSeconds(heartbeatIntervalSeconds);
        this.retryInterval = Duration.ofSeconds(retryIntervalSeconds);
        this.safetyMargin = Duration.ofSeconds(safetyMarginSeconds);
    }


    // =====================================================
    // START HEARTBEAT
    // =====================================================

    public LeaseHeartbeat startHeartbeat(TaskExecutionContext context) {
        Objects.requireNonNull(context, "Execution context is required");
        context.ensureOwnership();

        ClaimedProcessingTask task = context.getTask();
        LeaseHeartbeat heartbeat = new LeaseHeartbeat();

        log.debug("Starting heartbeat for taskId={}, claimToken={}", task.taskId(), task.claimToken());

        scheduleNext(context, heartbeat, heartbeatInterval);
        return heartbeat;
    }


    // =====================================================
    // RENEW LEASE
    // =====================================================

    private void renewLease(TaskExecutionContext context, LeaseHeartbeat heartbeat) {
        if (heartbeat.isStopped() || context.isOwnershipLost()) {
            return;
        }

        ClaimedProcessingTask task = context.getTask();

        // Catch long GC pauses or scheduler delays before issuing a renewal attempt.
        Duration remainingBeforeAttempt = context.getRemainingSafeLease(safetyMargin);
        if (remainingBeforeAttempt.compareTo(Duration.ZERO) <= 0) {
            context.markOwnershipLost();
            log.warn("Safe lease window elapsed before renewal attempt. " + "taskId={}, claimToken={}, lastConfirmedLockedUntil={}", task.taskId(), task.claimToken(), context.getLastConfirmedLockedUntil());
            return;
        }

        try {
            LeaseRenewalResult result = claimService.renewLease(task.taskId(), task.claimToken());

            if (!result.renewed()) {
                context.markOwnershipLost();
                log.warn("Lease renewal rejected for taskId={}, claimToken={}, databaseTime={}", task.taskId(), task.claimToken(), result.databaseTime());
                return;
            }

            context.updateConfirmedLease(result);
            log.debug("Lease renewed for taskId={}, claimToken={}, lockedUntil={}", task.taskId(), task.claimToken(), result.lockedUntil());

            scheduleNext(context, heartbeat, heartbeatInterval);

        } catch (RuntimeException exception) {
            if (!isTransientRenewalFailure(exception)) {
                context.markOwnershipLost();
                log.error("Non-transient failure during lease renewal. Stopping task. " + "taskId={}, claimToken={}, exceptionType={}", task.taskId(), task.claimToken(), exception.getClass().getSimpleName(), exception);
                return;
            }

            Duration remainingSafe = context.getRemainingSafeLease(safetyMargin);
            if (remainingSafe.compareTo(retryInterval) <= 0) {
                context.markOwnershipLost();
                log.error("Lease renewal failed and insufficient safe lease time remains for retry. " + "taskId={}, claimToken={}, remainingSafeSeconds={}, exceptionType={}", task.taskId(), task.claimToken(), Math.max(0L, remainingSafe.toSeconds()), exception.getClass().getSimpleName(), exception);
                return;
            }

            log.warn("Transient lease renewal failure; scheduling retry. " + "taskId={}, claimToken={}, retryInSeconds={}, remainingSafeSeconds={}, exceptionType={}", task.taskId(), task.claimToken(), retryInterval.toSeconds(), remainingSafe.toSeconds(), exception.getClass().getSimpleName());

            scheduleNext(context, heartbeat, retryInterval);
        }
    }


    private void scheduleNext(TaskExecutionContext context, LeaseHeartbeat heartbeat, Duration delay) {
        if (heartbeat.isStopped() || context.isOwnershipLost()) {
            return;
        }

        try {
            ScheduledFuture<?> future = leaseScheduler.schedule(() -> renewLease(context, heartbeat), Instant.now().plus(delay) );
            heartbeat.setNext(future);
        } catch (TaskRejectedException exception) {
            if (heartbeat.isStopped()) {
                return;
            }
            context.markOwnershipLost();
            log.warn("Unable to schedule lease renewal for taskId={}, claimToken={}", context.getTask().taskId(), context.getTask().claimToken(), exception);
        }
    }


    private boolean isTransientRenewalFailure(RuntimeException exception) {
        return exception instanceof TransientDataAccessException || exception instanceof RecoverableDataAccessException || exception instanceof DataAccessResourceFailureException || exception instanceof CannotCreateTransactionException || exception instanceof TransactionSystemException || exception instanceof TransactionTimedOutException;
    }


    // =====================================================
    // STOP HEARTBEAT
    // =====================================================

    public void stopHeartbeat(LeaseHeartbeat heartbeat) {
        if (heartbeat != null) {
            heartbeat.stop();
        }
    }


    // =====================================================
    // SELF-RESCHEDULING HANDLE
    // =====================================================

    public static final class LeaseHeartbeat {

        private final AtomicBoolean stopped = new AtomicBoolean(false);
        private final AtomicReference<ScheduledFuture<?>> currentFuture = new AtomicReference<>();

        void setNext(ScheduledFuture<?> nextFuture) {
            currentFuture.set(nextFuture);
            if (stopped.get() && nextFuture != null) {
                nextFuture.cancel(false);
                currentFuture.compareAndSet(nextFuture, null);
            }
        }

        void stop() {
            if (stopped.compareAndSet(false, true)) {
                ScheduledFuture<?> future = currentFuture.getAndSet(null);
                if (future != null) {
                    future.cancel(false);
                }
            }
        }

        boolean isStopped() {
            return stopped.get();
        }
    }
}

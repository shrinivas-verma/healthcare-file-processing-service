package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;

@Service
public class FileProcessingLeaseService {

    private static final Logger log = LoggerFactory.getLogger(FileProcessingLeaseService.class);

    private final FileProcessingTaskClaimService claimService;

    private final ThreadPoolTaskScheduler leaseScheduler;

    private final Duration heartbeatInterval;


    public FileProcessingLeaseService(
            FileProcessingTaskClaimService claimService,
            @Qualifier("fileProcessingLeaseScheduler") ThreadPoolTaskScheduler leaseScheduler,
            @Value("${app.processing.worker.lease-renewal-interval-seconds:30}") long heartbeatIntervalSeconds
    ) {
        if (heartbeatIntervalSeconds <= 0) {
            throw new IllegalArgumentException("Heartbeat interval must be positive");
        }

        this.claimService = claimService;
        this.leaseScheduler = leaseScheduler;
        this.heartbeatInterval = Duration.ofSeconds(heartbeatIntervalSeconds);
    }


    // =====================================================
    // START HEARTBEAT
    // =====================================================

    public ScheduledFuture<?> startHeartbeat(TaskExecutionContext context) {

        Objects.requireNonNull(context, "Execution context is required");

        context.ensureOwnership();
        ClaimedProcessingTask task = context.getTask();

        log.debug("Starting heartbeat for taskId={}, claimToken={}", task.taskId(), task.claimToken());

        return leaseScheduler.scheduleWithFixedDelay(() -> renewLease(context),

                Instant.now().plus(heartbeatInterval),

                heartbeatInterval);
    }


    // =====================================================
    // RENEW LEASE
    // =====================================================

    private void renewLease(TaskExecutionContext context) {

        if (context.isOwnershipLost()) {
            return;
        }

        ClaimedProcessingTask task = context.getTask();

        try {
            boolean renewed = claimService.renewLease(task.taskId(), task.claimToken());
            if (!renewed) {
                context.markOwnershipLost();
                log.warn("Lease renewal rejected for taskId={}, claimToken={}", task.taskId(), task.claimToken());
                return;
            }
            log.debug("Lease renewed for taskId={}, claimToken={}", task.taskId(), task.claimToken());

        } catch (RuntimeException exception) {
            context.markOwnershipLost();
            log.error("Unable to confirm task ownership during lease renewal. " + "taskId={}, claimToken={}", task.taskId(), task.claimToken(), exception);
        }
    }


    // =====================================================
    // STOP HEARTBEAT
    // =====================================================

    public void stopHeartbeat(ScheduledFuture<?> heartbeat) {

        if (heartbeat != null) {
            heartbeat.cancel(false);
        }
    }
}

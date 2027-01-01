package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;
import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import com.shrinivas.healthcare_file_processing_service.exception.PermanentProcessingException;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
@ConditionalOnProperty(prefix = "app.processing.executor", name = "enabled", havingValue = "true")
public class FileProcessingTaskExecutor {

    private static final Logger log = LoggerFactory.getLogger(FileProcessingTaskExecutor.class);

    private final FileProcessingTaskClaimService claimService;
    private final FileProcessingTaskPersistenceService persistenceService;
    private final FileProcessingLeaseService leaseService;
    private final FileProcessingTaskHandler processingHandler;
    private final ThreadPoolTaskExecutor executor;
    private final Semaphore workerSlots;
    private final ConcurrentMap<UUID, TaskExecutionContext> activeExecutions = new ConcurrentHashMap<>();
    private final AtomicBoolean acceptingTasks = new AtomicBoolean(true);


    public FileProcessingTaskExecutor(FileProcessingTaskClaimService claimService, FileProcessingTaskPersistenceService persistenceService, FileProcessingLeaseService leaseService, FileProcessingTaskHandler processingHandler, @Qualifier("fileProcessingExecutor") ThreadPoolTaskExecutor executor, @Value("${app.processing.executor.worker-count:3}") int workerCount) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("Worker count must be positive");
        }

        this.claimService = claimService;
        this.persistenceService = persistenceService;
        this.leaseService = leaseService;
        this.processingHandler = processingHandler;
        this.executor = executor;
        this.workerSlots = new Semaphore(workerCount);
    }


    public void dispatchAvailableTasks() {
        if (!acceptingTasks.get()) {
            return;
        }

        RuntimeException unexpectedFailure = null;
        List<ClaimedProcessingTask> tasksToRelease = new ArrayList<>();

        synchronized (this) {
            if (!acceptingTasks.get()) {
                return;
            }

            int reservedSlots = workerSlots.drainPermits();
            if (reservedSlots == 0) {
                return;
            }

            int heldSlots = 0;
            List<ClaimedProcessingTask> claimedTasks = List.of();
            int index = 0;

            try {
                claimedTasks = claimService.claimTasks(reservedSlots);

                while (index < claimedTasks.size()) {
                    ClaimedProcessingTask task = claimedTasks.get(index);

                    if ( !acceptingTasks.get() ) {
                        tasksToRelease.add(task);
                        heldSlots++;
                        index++;
                        continue;
                    }

                    if (trySubmitTask(task)) {
                        heldSlots++;
                    } else {
                        tasksToRelease.add(task);
                        heldSlots++;
                    }
                    index++;
                }

            } catch (RuntimeException exception) {
                unexpectedFailure = exception;
                while (index < claimedTasks.size()) {
                    tasksToRelease.add(claimedTasks.get(index));
                    heldSlots++;
                    index++;
                }
            } finally {
                int unusedSlots = reservedSlots - heldSlots;
                if (unusedSlots > 0) {
                    workerSlots.release(unusedSlots);
                }
            }
        }

        // Release unstarted DB claims outside the synchronized block.
        for (ClaimedProcessingTask task : tasksToRelease) {
            releaseUnstartedClaim(task);
        }

        if (unexpectedFailure != null) {
            throw unexpectedFailure;
        }
    }


    private boolean trySubmitTask(ClaimedProcessingTask task) {
        try {
            executor.execute(() -> executeTask(task));
            return true;
        } catch (TaskRejectedException exception) {
            log.warn("Executor rejected taskId={}", task.taskId());
            return false;
        }
    }


    private void releaseUnstartedClaim(ClaimedProcessingTask task) {
        try {
            tryReleaseClaim(task);
        } finally {
            workerSlots.release();
        }
    }


    private void tryReleaseClaim(ClaimedProcessingTask task) {
        try {
            boolean released = persistenceService.releaseUnsubmittedClaim(task.taskId(), task.claimToken());
            if (!released) {
                log.warn("Unable to release claim for taskId={}", task.taskId());
            }
        } catch (RuntimeException persistenceException) {
            log.error("Claim release failed for taskId={}. Lease recovery will handle the task.", task.taskId(), persistenceException);
        }
    }


    private void executeTask(ClaimedProcessingTask task) {
        TaskExecutionContext context = new TaskExecutionContext(task);
        LeaseHeartbeat heartbeat = null;

        try {
            if (!acceptingTasks.get()) {
                log.info("Skipping unstarted task because shutdown has started. taskId={}", task.taskId());
                tryReleaseClaim(task);
                return;
            }

            activeExecutions.put(task.claimToken(), context);

            LeaseRenewalResult initialRenewal = claimService.renewLease(task.taskId(), task.claimToken());
            if (!initialRenewal.renewed()) {
                context.markOwnershipLost();
                log.warn("Task ownership invalid before execution. taskId={}", task.taskId());
                return;
            }
            context.updateConfirmedLease(initialRenewal);

            heartbeat = leaseService.startHeartbeat(context);

            context.ensureOwnership();

            if (processTask(context)) {
                context.ensureOwnership();

                boolean completed = persistenceService.markCompleted(task.taskId(), task.claimToken());
                if (!completed) {
                    context.markOwnershipLost();
                    log.warn("Task completion rejected. taskId={}", task.taskId());
                }
            }

        } catch (LostTaskOwnershipException exception) {
            log.warn("Task execution stopped after ownership loss. taskId={}", task.taskId());
        } catch (RuntimeException exception) {
            log.error("Task infrastructure operation failed. taskId={}, exceptionType={}. " + "Lease recovery will handle unfinished tasks.", task.taskId(), exception.getClass().getSimpleName());
        } finally {
            try {
                leaseService.stopHeartbeat(heartbeat);
            } finally {
                activeExecutions.remove(task.claimToken());
                workerSlots.release();
            }
        }
    }


    private boolean processTask(TaskExecutionContext context) {
        ClaimedProcessingTask task = context.getTask();

        try {
            processingHandler.process(context);
            return true;
        } catch (LostTaskOwnershipException exception) {
            throw exception;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.warn("Task processing interrupted. taskId={}", task.taskId());
            return false;
        } catch (PermanentProcessingException exception) {
            context.ensureOwnership();

            boolean updated = persistenceService.markPermanentFailure(task.taskId(), task.claimToken(), exception.getErrorCode(), "Permanent processing failure");
            if (!updated) {
                context.markOwnershipLost();
            }
            return false;
        } catch (Exception exception) {
            context.ensureOwnership();

            boolean updated = persistenceService.markRetryableFailure(task.taskId(), task.claimToken(), "PROCESSING_ERROR", "File processing failed");
            log.warn("Processing failure. taskId={}, exceptionType={}", task.taskId(), exception.getClass().getSimpleName());

            if (!updated) {
                context.markOwnershipLost();
            }
            return false;
        }
    }


    @PreDestroy
    public void stopAcceptingTasks() {
        if (acceptingTasks.compareAndSet(true, false)) {
            log.info("File processing executor stopped accepting new tasks. activeExecutions={}", activeExecutions.size());
        }
    }


    public boolean isAcceptingTasks() {
        return acceptingTasks.get();
    }


    public int getAvailableWorkerSlots() {
        return workerSlots.availablePermits();
    }


    public int getActiveExecutionCount() {
        return activeExecutions.size();
    }
}

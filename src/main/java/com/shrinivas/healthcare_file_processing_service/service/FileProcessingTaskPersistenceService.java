package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.config.FileProcessingWorkerIdentity;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;
import com.shrinivas.healthcare_file_processing_service.repository.FileProcessingTaskRepository;
import com.shrinivas.healthcare_file_processing_service.util.FileProcessingTaskOwnership;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@Transactional(propagation = Propagation.REQUIRES_NEW, isolation = Isolation.READ_COMMITTED)
public class FileProcessingTaskPersistenceService {

    private final FileProcessingTaskRepository taskRepository;

    private final FileProcessingWorkerIdentity workerIdentity;

    private final long initialBackoffSeconds;

    private final long maxBackoffSeconds;


    public FileProcessingTaskPersistenceService(
            FileProcessingTaskRepository taskRepository,
            FileProcessingWorkerIdentity workerIdentity,
            @Value("${app.processing.task.initial-backoff-seconds:5}") long initialBackoffSeconds,
            @Value("${app.processing.task.max-backoff-seconds:300}") long maxBackoffSeconds
    ) {

        if (initialBackoffSeconds <= 0) {
            throw new IllegalArgumentException("Initial backoff must be positive");
        }

        if (maxBackoffSeconds < initialBackoffSeconds) {
            throw new IllegalArgumentException("Maximum backoff must not be smaller than initial backoff");
        }

        this.taskRepository = taskRepository;
        this.workerIdentity = workerIdentity;
        this.initialBackoffSeconds = initialBackoffSeconds;
        this.maxBackoffSeconds = maxBackoffSeconds;
    }


    // =====================================================
    // COMPLETE TASK
    // =====================================================

    public boolean markCompleted(UUID taskId, UUID claimToken) {

        validateIdentifiers(taskId, claimToken);

        Optional<FileProcessingTask> optionalTask = taskRepository.findByIdForUpdate(taskId);
        if (optionalTask.isEmpty()) {
            return false;
        }
        FileProcessingTask task = optionalTask.get();

        Instant now = getDatabaseTime();

        if (!hasActiveOwnership(task, claimToken, now)) {
            return false;
        }

        task.setStatus(FileProcessingTaskStatus.COMPLETED);
        task.setCompletedAt(now);
        task.setErrorCode(null);
        task.setLastError(null);
        task.setNextAttemptAt(null);
        task.setUpdatedAt(now);
        clearClaim(task);

        return true;
    }


    // =====================================================
    // RETRYABLE FAILURE
    // =====================================================

//    attempt counter not increased here
    public boolean markRetryableFailure(UUID taskId, UUID claimToken, String errorCode, String errorMessage) {

        validateIdentifiers(taskId, claimToken);
        validateErrorCode(errorCode);

        Optional<FileProcessingTask> optionalTask = taskRepository.findByIdForUpdate(taskId);
        if (optionalTask.isEmpty()) {
            return false;
        }
        FileProcessingTask task = optionalTask.get();

        Instant now = getDatabaseTime();

        if (!hasActiveOwnership(task, claimToken, now)) {
            return false;
        }

        task.setErrorCode(errorCode);
        task.setLastError(errorMessage);
        task.setUpdatedAt(now);

        if (task.getAttemptCount() >= task.getMaxAttempts()) {
            task.setStatus(FileProcessingTaskStatus.FAILED);
            task.setCompletedAt(now);
            task.setNextAttemptAt(null);
        } else {
            long retryDelaySeconds = calculateBackoffSeconds(task.getAttemptCount());
            task.setStatus(FileProcessingTaskStatus.RETRYING);
            task.setNextAttemptAt(now.plusSeconds(retryDelaySeconds));
            task.setCompletedAt(null);
        }

        clearClaim(task);

        return true;
    }


    // =====================================================
    // PERMANENT FAILURE
    // =====================================================

    public boolean markPermanentFailure(UUID taskId, UUID claimToken, String errorCode, String errorMessage) {

        validateIdentifiers(taskId, claimToken);
        validateErrorCode(errorCode);

        Optional<FileProcessingTask> optionalTask = taskRepository.findByIdForUpdate(taskId);
        if (optionalTask.isEmpty()) {
            return false;
        }
        FileProcessingTask task = optionalTask.get();

        Instant now = getDatabaseTime();

        if (!hasActiveOwnership(task, claimToken, now)) {
            return false;
        }

        task.setStatus(FileProcessingTaskStatus.FAILED);
        task.setErrorCode(errorCode);
        task.setLastError(errorMessage);
        task.setCompletedAt(now);
        task.setNextAttemptAt(null);
        task.setUpdatedAt(now);
        clearClaim(task);

        return true;
    }


    // =====================================================
    // RELEASE CLAIM WHEN EXECUTOR REJECTS SUBMISSION
    // =====================================================

    public boolean releaseUnsubmittedClaim(UUID taskId, UUID claimToken) {

        validateIdentifiers(taskId, claimToken);

        Optional<FileProcessingTask> optionalTask = taskRepository.findByIdForUpdate(taskId);
        if (optionalTask.isEmpty()) {
            return false;
        }
        FileProcessingTask task = optionalTask.get();

        Instant now = getDatabaseTime();

        if (!hasActiveOwnership(task, claimToken, now)) {
            return false;
        }

        int restoredAttemptCount = task.getAttemptCount() - 1;
        task.setAttemptCount(restoredAttemptCount);

        if (restoredAttemptCount == 0) {
            task.setStatus(FileProcessingTaskStatus.PENDING);
            task.setStartedAt(null);
        } else {
            task.setStatus(FileProcessingTaskStatus.RETRYING);
        }

        task.setNextAttemptAt(now.plusSeconds(1));
        task.setCompletedAt(null);
        task.setUpdatedAt(now);
        clearClaim(task);

        return true;
    }


    // =====================================================
    // HELPER METHODS
    // =====================================================

    private boolean hasActiveOwnership(FileProcessingTask task, UUID claimToken, Instant now) {
        return FileProcessingTaskOwnership.hasActiveOwnership(task, workerIdentity.getWorkerId(), claimToken, now);
    }


    private void clearClaim(FileProcessingTask task) {
        task.setLockedBy(null);
        task.setLockedUntil(null);
        task.setClaimToken(null);
    }


    private Instant getDatabaseTime() {
        return Instant.ofEpochMilli(taskRepository.getDatabaseTimeMillis());
    }


    private long calculateBackoffSeconds(int attemptCount) {
        long delay = initialBackoffSeconds;
        for (int i = 1; i < attemptCount; i++) {
            if (delay > maxBackoffSeconds / 2) {
                return maxBackoffSeconds;
            }
            delay = delay * 2;
        }
        return Math.min(delay, maxBackoffSeconds);
    }


    private void validateIdentifiers(UUID taskId, UUID claimToken) {
        Objects.requireNonNull(taskId, "Task ID is required");
        Objects.requireNonNull(claimToken, "Claim token is required");
    }


    private void validateErrorCode(String errorCode) {
        if (errorCode == null || errorCode.isBlank() || errorCode.length() > 100) {
            throw new IllegalArgumentException("Error code must contain 1 to 100 characters");
        }
    }
}

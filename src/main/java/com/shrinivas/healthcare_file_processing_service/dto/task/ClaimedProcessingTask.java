package com.shrinivas.healthcare_file_processing_service.dto.task;

import java.time.Instant;
import java.util.UUID;

public record ClaimedProcessingTask(
        UUID taskId,
        UUID eventId,
        UUID jobId,
        UUID fileId,
        UUID organizationId,
        String jobType,
        String workerId,
        UUID claimToken,
        int attemptCount,
        int maxAttempts,
        Instant lockedUntil
) {
}
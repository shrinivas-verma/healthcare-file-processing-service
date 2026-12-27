package com.shrinivas.healthcare_file_processing_service.util;

import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;

import java.time.Instant;
import java.util.UUID;

public final class FileProcessingTaskOwnership {

    private FileProcessingTaskOwnership() {
    }

    public static boolean hasActiveOwnership(FileProcessingTask task, String workerId, UUID claimToken, Instant now) {

        return task.getStatus() == FileProcessingTaskStatus.PROCESSING

                && workerId.equals(task.getLockedBy())

                && claimToken.equals(task.getClaimToken())

                && task.getLockedUntil() != null

                && task.getLockedUntil().isAfter(now);
    }
}
package com.shrinivas.healthcare_file_processing_service.dto.task;

import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import lombok.Getter;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public final class TaskExecutionContext {

    @Getter
    private final ClaimedProcessingTask task;

    private final AtomicBoolean ownershipLost = new AtomicBoolean(false);


    public TaskExecutionContext(ClaimedProcessingTask task) {
        this.task = Objects.requireNonNull(task, "Claimed task is required");
    }


    public boolean isOwnershipLost() {
        return ownershipLost.get();
    }


    public void markOwnershipLost() {
        ownershipLost.set(true);
    }


    public void ensureOwnership() {
        if (ownershipLost.get()) {
            throw new LostTaskOwnershipException("Ownership lost for task: " + task.taskId());
        }
    }
}

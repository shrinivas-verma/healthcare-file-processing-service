package com.shrinivas.healthcare_file_processing_service.dto.task;

import com.shrinivas.healthcare_file_processing_service.exception.LostTaskOwnershipException;
import lombok.Getter;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

public final class TaskExecutionContext {

    @Getter
    private final ClaimedProcessingTask task;

    private final AtomicBoolean ownershipLost = new AtomicBoolean(false);

    private final LongSupplier leaseElapsedClockNanos;

    private volatile ConfirmedLease confirmedLease;


    public TaskExecutionContext(ClaimedProcessingTask task) {
        this(task, () -> System.nanoTime());
    }


    public TaskExecutionContext(ClaimedProcessingTask task, LongSupplier leaseElapsedClockNanos) {
        this.task = Objects.requireNonNull(task, "Claimed task is required");
        this.leaseElapsedClockNanos = Objects.requireNonNull(leaseElapsedClockNanos, "Lease elapsed clock is required");
        this.confirmedLease = new ConfirmedLease(null, task.lockedUntil(), leaseElapsedClockNanos.getAsLong());
    }


    public boolean isOwnershipLost() {
        return ownershipLost.get();
    }


    public void markOwnershipLost() {
        ownershipLost.compareAndSet(false, true);
    }


    public void ensureOwnership() {
        if (ownershipLost.get()) {
            throw new LostTaskOwnershipException("Ownership lost for task: " + task.taskId());
        }
    }


    public void updateConfirmedLease(LeaseRenewalResult renewalResult) {
        Objects.requireNonNull(renewalResult, "Lease renewal result is required");
        if (!renewalResult.renewed()) {
            throw new IllegalArgumentException("Cannot update confirmed lease from a rejected renewal result");
        }
        if (ownershipLost.get()) {
            return;
        }
        this.confirmedLease = new ConfirmedLease(renewalResult.databaseTime(), renewalResult.lockedUntil(), leaseElapsedClockNanos.getAsLong());
    }


    public Instant getLastConfirmedLockedUntil() {
        return confirmedLease.lockedUntil();
    }


    public Duration getRemainingLease() {
        return confirmedLease.remainingAt(leaseElapsedClockNanos.getAsLong());
    }


    public Duration getRemainingSafeLease(Duration safetyMargin) {
        Objects.requireNonNull(safetyMargin, "Safety margin is required");
        return getRemainingLease().minus(safetyMargin);
    }


    private record ConfirmedLease(Instant databaseTime, Instant lockedUntil, long recordedAtNanos) {
        Duration remainingAt(long currentNanos) {
            if (databaseTime == null) {
                if (lockedUntil == null) {
                    return Duration.ZERO;
                }
                return Duration.between(Instant.now(), lockedUntil);
            }
            Duration initialRemaining = Duration.between(databaseTime, lockedUntil);
            long elapsedNanos = Math.max(0L, currentNanos - recordedAtNanos);
            return initialRemaining.minus(Duration.ofNanos(elapsedNanos));
        }
    }
}

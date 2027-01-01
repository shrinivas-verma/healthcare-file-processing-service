package com.shrinivas.healthcare_file_processing_service.dto.task;

import java.time.Duration;
import java.time.Instant;

public record ConfirmedLease(Instant databaseTime, Instant lockedUntil, long recordedAtNanos) {

    public Duration remainingAt(long currentNanos) {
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

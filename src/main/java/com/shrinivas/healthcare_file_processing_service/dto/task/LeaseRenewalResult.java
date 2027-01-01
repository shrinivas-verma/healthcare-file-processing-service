package com.shrinivas.healthcare_file_processing_service.dto.task;

import java.time.Instant;
import java.util.Objects;

public record LeaseRenewalResult(boolean renewed, Instant databaseTime, Instant lockedUntil) {

    public LeaseRenewalResult {
        if (renewed) {
            Objects.requireNonNull(databaseTime, "Database time is required when lease is renewed");
            Objects.requireNonNull(lockedUntil, "Locked-until timestamp is required when lease is renewed");
            if (!lockedUntil.isAfter(databaseTime)) {
                throw new IllegalArgumentException("lockedUntil must be after databaseTime");
            }
        } else if (lockedUntil != null) {
            throw new IllegalArgumentException("lockedUntil must be null when lease renewal is rejected");
        }
    }

    public static LeaseRenewalResult renewed(Instant databaseTime, Instant lockedUntil) {
        return new LeaseRenewalResult(true, databaseTime, lockedUntil);
    }

    public static LeaseRenewalResult rejected(Instant databaseTime) {
        return new LeaseRenewalResult(false, databaseTime, null);
    }
}

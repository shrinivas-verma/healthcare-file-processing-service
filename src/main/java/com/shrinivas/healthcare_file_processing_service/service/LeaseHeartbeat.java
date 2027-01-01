package com.shrinivas.healthcare_file_processing_service.service;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

// =====================================================
// SELF-RESCHEDULING HANDLE
// =====================================================

public final class LeaseHeartbeat {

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

    public boolean isStopped() {
        return stopped.get();
    }
}

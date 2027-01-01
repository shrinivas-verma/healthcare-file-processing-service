package com.shrinivas.healthcare_file_processing_service.service;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(prefix = "app.processing.executor", name = "enabled", havingValue = "true")
public class FileProcessingTaskScheduler {

    private static final Logger log = LoggerFactory.getLogger(FileProcessingTaskScheduler.class);

    private final FileProcessingTaskExecutor taskExecutor;
    private final FileProcessingTaskClaimService claimService;
    private final int recoveryBatchSize;
    private final AtomicBoolean shutdownStarted = new AtomicBoolean(false);


    public FileProcessingTaskScheduler(FileProcessingTaskExecutor taskExecutor, FileProcessingTaskClaimService claimService, @Value("${app.processing.recovery.batch-size:10}") int recoveryBatchSize) {
        if (recoveryBatchSize <= 0) {
            throw new IllegalArgumentException("Recovery batch size must be positive");
        }
        this.taskExecutor = taskExecutor;
        this.claimService = claimService;
        this.recoveryBatchSize = recoveryBatchSize;
    }


    @Scheduled(fixedDelayString = "${app.processing.executor.poll-interval-ms:2000}")
    public void pollAndDispatchTasks() {
        if (shutdownStarted.get()) {
            return;
        }

        try {
            taskExecutor.dispatchAvailableTasks();
        } catch (RuntimeException exception) {
            log.error("Task polling cycle failed. Next poll will retry. exceptionType={}", exception.getClass().getSimpleName(), exception);
        }
    }


    @Scheduled(fixedDelayString = "${app.processing.recovery.poll-interval-ms:30000}")
    public void recoverExpiredExhaustedTasks() {
        if (shutdownStarted.get()) {
            return;
        }

        try {
            int recoveredCount = claimService.recoverExpiredExhaustedTasks(recoveryBatchSize);
            if (recoveredCount > 0) {
                log.warn("Marked {} expired exhausted task(s) as FAILED", recoveredCount);
            }
        } catch (RuntimeException exception) {
            log.error("Expired task recovery cycle failed. Next cycle will retry. exceptionType={}", exception.getClass().getSimpleName(), exception);
        }
    }


    @PreDestroy
    public void stopScheduling() {
        if (shutdownStarted.compareAndSet(false, true)) {
            log.info("Stopping file processing task scheduler");
            taskExecutor.stopAcceptingTasks();
        }
    }
}

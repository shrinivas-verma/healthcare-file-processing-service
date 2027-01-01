package com.shrinivas.healthcare_file_processing_service.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class FileProcessingTaskSchedulerTest {

    private static final int RECOVERY_BATCH_SIZE = 10;

    private FileProcessingTaskExecutor taskExecutor;
    private FileProcessingTaskClaimService claimService;
    private FileProcessingTaskScheduler scheduler;


    @BeforeEach
    void setUp() {
        taskExecutor = mock(FileProcessingTaskExecutor.class);
        claimService = mock(FileProcessingTaskClaimService.class);
        scheduler = new FileProcessingTaskScheduler(
                taskExecutor,
                claimService,
                RECOVERY_BATCH_SIZE
        );
    }


    @Test
    void shouldDispatchAvailableTasks() {
        scheduler.pollAndDispatchTasks();

        verify(taskExecutor).dispatchAvailableTasks();
    }


    @Test
    void shouldContinuePollingAfterDispatchException() {
        doThrow(new RuntimeException("Database temporarily unavailable"))
                .doNothing()
                .when(taskExecutor)
                .dispatchAvailableTasks();

        scheduler.pollAndDispatchTasks();
        scheduler.pollAndDispatchTasks();

        verify(taskExecutor, times(2)).dispatchAvailableTasks();
    }


    @Test
    void shouldRecoverExpiredExhaustedTasks() {
        when(claimService.recoverExpiredExhaustedTasks(RECOVERY_BATCH_SIZE)).thenReturn(2);

        scheduler.recoverExpiredExhaustedTasks();

        verify(claimService).recoverExpiredExhaustedTasks(RECOVERY_BATCH_SIZE);
    }


    @Test
    void shouldStopDispatchAndRecoveryWhenShutdownStarts() {
        scheduler.stopScheduling();

        scheduler.pollAndDispatchTasks();
        scheduler.recoverExpiredExhaustedTasks();

        verify(taskExecutor).stopAcceptingTasks();
        verify(taskExecutor, never()).dispatchAvailableTasks();
        verifyNoInteractions(claimService);
    }
}

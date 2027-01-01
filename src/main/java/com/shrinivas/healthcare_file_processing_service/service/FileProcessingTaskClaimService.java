package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.config.FileProcessingWorkerIdentity;
import com.shrinivas.healthcare_file_processing_service.dto.task.ClaimedProcessingTask;
import com.shrinivas.healthcare_file_processing_service.dto.task.LeaseRenewalResult;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;
import com.shrinivas.healthcare_file_processing_service.repository.FileProcessingTaskRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;

import com.shrinivas.healthcare_file_processing_service.util.FileProcessingTaskOwnership;

@Service
public class FileProcessingTaskClaimService {
    private final FileProcessingTaskRepository fileProcessingTaskRepository;
    private final int batchSize;
    private final int leaseDuration;
    private final FileProcessingWorkerIdentity fileProcessingWorkerIdentity;
    private final long leaseRenewalIntervalSeconds;

    public FileProcessingTaskClaimService(FileProcessingTaskRepository fileProcessingTaskRepository,
                                          @Value("${app.processing.worker.claim-batch-size:2}") int batchSize,
                                          @Value("${app.processing.worker.lease-duration-seconds:120}") int leaseDuration,
                                          FileProcessingWorkerIdentity fileProcessingWorkerIdentity,
                                          @Value("${app.processing.worker.lease-renewal-interval-seconds:30}") long leaseRenewalIntervalSeconds )
    {
        if(batchSize<=0){
            throw new IllegalArgumentException("claim batch size must be positive");
        }
        if(leaseDuration<=0){
            throw new IllegalArgumentException("Lease duration must be positive");
        }
        if(leaseRenewalIntervalSeconds<=0 || leaseRenewalIntervalSeconds>=leaseDuration){
            throw new IllegalArgumentException("Renewal interval must be positive and smaller than lease duration");
        }

        this.fileProcessingTaskRepository = fileProcessingTaskRepository;
        this.batchSize = batchSize;
        this.leaseDuration=leaseDuration;
        this.fileProcessingWorkerIdentity = fileProcessingWorkerIdentity;
        this.leaseRenewalIntervalSeconds=leaseRenewalIntervalSeconds;
    }


    @Transactional(
            propagation = Propagation.REQUIRES_NEW,
            isolation = Isolation.READ_COMMITTED
    )
    public List<ClaimedProcessingTask> claimTasks(int availableWorkerSlots){
        if(availableWorkerSlots<0){
            throw new IllegalArgumentException("Available worker slots cannot be negative");
        }
        if(availableWorkerSlots==0){
            return List.of();
        }

        int effectiveBatchSize=Math.min(batchSize,availableWorkerSlots);

        List<FileProcessingTask> taskList= fileProcessingTaskRepository.findClaimableTasksForUpdate(effectiveBatchSize);

        if(taskList.isEmpty()){
            return List.of();
        }

        Instant now= getDatabaseTime();
        Instant lockedUntil=now.plusSeconds(leaseDuration);
        String workerId=fileProcessingWorkerIdentity.getWorkerId();

        List<ClaimedProcessingTask> claimedTasks=new ArrayList<>(taskList.size());

        for(FileProcessingTask task:taskList){
            UUID claimToken=UUID.randomUUID();
            task.setStatus(FileProcessingTaskStatus.PROCESSING);
            task.setAttemptCount(task.getAttemptCount()+1);
            task.setLockedBy(workerId);
            task.setLockedUntil(lockedUntil);
            task.setClaimToken(claimToken);
            task.setNextAttemptAt(null);
            task.setCompletedAt(null);
            task.setUpdatedAt(now);

            if(task.getStartedAt() == null){
                task.setStartedAt(now);
            }
            claimedTasks.add(toClaimedTask(task));
        }

        return List.copyOf(claimedTasks);
    }

    private Instant getDatabaseTime() {
        return Instant.ofEpochMilli(fileProcessingTaskRepository.getDatabaseTimeMillis());
    }

    private ClaimedProcessingTask toClaimedTask(FileProcessingTask task) {
        return new ClaimedProcessingTask(
                task.getId(),
                task.getInboxEvent().getEventId(),
                task.getJobId(),
                task.getFileId(),
                task.getOrganizationId(),
                task.getJobType(),
                task.getLockedBy(),
                task.getClaimToken(),
                task.getAttemptCount(),
                task.getMaxAttempts(),
                task.getLockedUntil()
        );
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, isolation = Isolation.READ_COMMITTED)
    public LeaseRenewalResult renewLease(UUID taskId, UUID claimToken) {
        Objects.requireNonNull(taskId, "Task ID is required");
        Objects.requireNonNull(claimToken, "Claim token is required");

        Optional<FileProcessingTask> processingTask = fileProcessingTaskRepository.findByIdForUpdate(taskId);
        Instant now = getDatabaseTime();

        if (processingTask.isEmpty()) {
            return LeaseRenewalResult.rejected(now);
        }

        FileProcessingTask task = processingTask.get();

        if (!FileProcessingTaskOwnership.hasActiveOwnership(task, fileProcessingWorkerIdentity.getWorkerId(), claimToken, now)) {
            return LeaseRenewalResult.rejected(now);
        }

        Instant newLockedUntil = now.plusSeconds(leaseDuration);
        task.setLockedUntil(newLockedUntil);
        task.setUpdatedAt(now);

        return LeaseRenewalResult.renewed(now, newLockedUntil);
    }


    // =====================================================
    // RECOVER EXPIRED TASKS WITH NO REMAINING ATTEMPTS
    // =====================================================

    @Transactional(propagation = Propagation.REQUIRES_NEW, isolation = Isolation.READ_COMMITTED)
    public int recoverExpiredExhaustedTasks(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Recovery batch size must be positive");
        }

        // 1. Lock expired tasks that cannot be retried
        List<FileProcessingTask> tasks = fileProcessingTaskRepository.findExpiredExhaustedTasksForUpdate(batchSize);

        if (tasks.isEmpty()) {
            return 0;
        }

        Instant now = getDatabaseTime();

        // 2. Transition tasks into terminal FAILED status
        for (FileProcessingTask task : tasks) {

            task.setStatus(FileProcessingTaskStatus.FAILED);

            task.setErrorCode("LEASE_EXPIRED_MAX_ATTEMPTS");

            task.setLastError("Worker lease expired and no processing " + "attempts remain");

            task.setCompletedAt(now);

            task.setUpdatedAt(now);

            task.setNextAttemptAt(null);

            task.setLockedBy(null);

            task.setLockedUntil(null);

            task.setClaimToken(null);
        }
        
        // 3. Return number of recovered tasks
        return tasks.size();
    }





}


















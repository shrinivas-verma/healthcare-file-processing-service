package com.shrinivas.healthcare_file_processing_service.repository;

import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface FileProcessingTaskRepository extends JpaRepository<FileProcessingTask, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO file_processing_task
            (
                id,
                inbox_event_id,
                job_id,
                file_id,
                organization_id,
                job_type,
                status,
                max_attempts
            )
            VALUES
            (
                :taskId,
                :eventId,
                :jobId,
                :fileId,
                :organizationId,
                :jobType,
                :status,
                :maxAttempts
            )
            ON CONFLICT (job_id) DO NOTHING
            """, nativeQuery = true)
    int insertPendingTask(
            @Param("taskId") UUID taskId,
            @Param("eventId") UUID eventId,
            @Param("jobId") UUID jobId,
            @Param("fileId") UUID fileId,
            @Param("organizationId") UUID organizationId,
            @Param("jobType") String jobType,
            @Param("status") String status,
            @Param("maxAttempts") int maxAttempts );

    Optional<FileProcessingTask> findByJobId(UUID jobId);

    List<FileProcessingTask> findAllByInboxEvent_EventId(UUID eventId);

    long countByStatus(FileProcessingTaskStatus status);

    // =====================================================
    // TASK CLAIMING
    // =====================================================

    @Query(value = """
            SELECT t.*
            FROM file_processing_task t
            WHERE t.attempt_count < t.max_attempts
              AND
              (
                  (
                      t.status IN ('PENDING', 'RETRYING')
                      AND t.next_attempt_at <= CURRENT_TIMESTAMP
                  )
                  OR
                  (
                      t.status = 'PROCESSING'
                      AND t.locked_until <= CURRENT_TIMESTAMP
                  )
              )
            ORDER BY
                CASE
                    WHEN t.status = 'PROCESSING'
                        THEN t.locked_until
                    ELSE t.next_attempt_at
                END,
                t.created_at,
                t.id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<FileProcessingTask> findClaimableTasksForUpdate(@Param("batchSize") int batchSize);

    // =====================================================
    // EXHAUSTED TASK RECOVERY
    // =====================================================

    @Query(value = """
            SELECT t.*
            FROM file_processing_task t
            WHERE t.status = 'PROCESSING'
              AND t.locked_until <= CURRENT_TIMESTAMP
              AND t.attempt_count >= t.max_attempts
            ORDER BY t.locked_until, t.id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<FileProcessingTask> findExpiredExhaustedTasksForUpdate(@Param("batchSize") int batchSize);

    // =====================================================
    // SINGLE TASK LOCKING
    // =====================================================

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            SELECT t
            FROM FileProcessingTask t
            WHERE t.id = :taskId
            """)
    Optional<FileProcessingTask> findByIdForUpdate(@Param("taskId") UUID taskId);

    // =====================================================
    // DATABASE CLOCK
    // =====================================================

    @Query(value = """
            SELECT CAST(
                FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)
                AS BIGINT
            )
            """, nativeQuery = true)
    long getDatabaseTimeMillis();
}
package com.shrinivas.healthcare_file_processing_service.repository;

import com.shrinivas.healthcare_file_processing_service.model.FileProcessingTask;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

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

            @Param("maxAttempts") int maxAttempts);


    Optional<FileProcessingTask> findByJobId(UUID jobId);


    List<FileProcessingTask> findAllByInboxEvent_EventId(UUID eventId);


    long countByStatus(FileProcessingTaskStatus status);
}
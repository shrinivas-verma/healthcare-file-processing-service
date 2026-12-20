package com.shrinivas.healthcare_file_processing_service.repository;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public class FileProcessingTaskRepository {

    private final JdbcClient jdbcClient;

    public FileProcessingTaskRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public int insertPendingTask(UUID taskId, FileUploadedEventPayload event, int maxAttempts) {

        String sql = """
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
                """;

        return jdbcClient.sql(sql)

                .param("taskId", taskId)

                .param("eventId", event.eventId())

                .param("jobId", event.jobId())

                .param("fileId", event.fileId())

                .param("organizationId", event.organizationId())

                .param("jobType", event.jobType())

                .param("status", FileProcessingTaskStatus.PENDING.name())

                .param("maxAttempts", maxAttempts)

                .update();
    }
}
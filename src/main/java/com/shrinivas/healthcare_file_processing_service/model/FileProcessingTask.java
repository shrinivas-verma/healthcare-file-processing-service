package com.shrinivas.healthcare_file_processing_service.model;

import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.ForeignKey;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.Getter;
import lombok.Setter;
import lombok.NoArgsConstructor;
import lombok.AccessLevel;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "file_processing_task",
        uniqueConstraints = {
                @UniqueConstraint(name = "uk_task_inbox_event", columnNames = "inbox_event_id"),
                @UniqueConstraint(name = "uk_task_job_id", columnNames = "job_id")})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class FileProcessingTask {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;


    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "inbox_event_id", nullable = false, updatable = false, foreignKey = @ForeignKey(name = "fk_task_inbox_event"))
    private InboxEvent inboxEvent;


    @Column(name = "job_id", nullable = false, updatable = false)
    private UUID jobId;


    @Column(name = "file_id", nullable = false, updatable = false)
    private UUID fileId;


    @Column(name = "organization_id", nullable = false, updatable = false)
    private UUID organizationId;


    @Column(name = "job_type", nullable = false, length = 100, updatable = false)
    private String jobType;


    @Setter
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 30)
    private FileProcessingTaskStatus status;


    @Setter
    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;


    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts;


    @Setter
    @Column(name = "next_attempt_at")
    private Instant nextAttemptAt;


    @Setter
    @Column(name = "locked_by", length = 100)
    private String lockedBy;


    @Setter
    @Column(name = "locked_until")
    private Instant lockedUntil;


    @Setter
    @Column(name = "claim_token")
    private UUID claimToken;


    @Setter
    @Column(name = "error_code", length = 100)
    private String errorCode;


    @Setter
    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;


    @Setter
    @Column(name = "started_at")
    private Instant startedAt;


    @Setter
    @Column(name = "completed_at")
    private Instant completedAt;


    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;


    @Setter
    @Column(name = "updated_at", nullable = false, insertable = false)
    private Instant updatedAt;
}
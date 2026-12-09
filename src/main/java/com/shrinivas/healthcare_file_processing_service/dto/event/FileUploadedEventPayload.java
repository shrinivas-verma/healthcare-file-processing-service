package com.shrinivas.healthcare_file_processing_service.dto.event;

import java.time.Instant;
import java.util.UUID;

public record FileUploadedEventPayload(

        UUID eventId,
        String eventType,
        int schemaVersion,

        UUID organizationId,
        UUID fileId,
        UUID jobId,
        String correlationId,

        String bucket,
        String objectKey,

        String originalFileName,
        long fileSize,
        String contentType,
        String checksum,

        String jobType,
        Instant occurredAt

) {
}
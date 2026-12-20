package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.constant.EventConstants;
import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.exception.InvalidEventException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.regex.Pattern;

@Component
public class FileUploadedEventValidator {

    private static final Pattern SHA256_PATTERN = Pattern.compile("^[a-fA-F0-9]{64}$");

    public void validate(ConsumerRecord<String, FileUploadedEventPayload> record) {
        FileUploadedEventPayload event = record.value();

        if (event == null) {
            throw new InvalidEventException("File uploaded event must not be null");
        }

        validateRequiredId(event.eventId(), "eventId");
        validateRequiredId(event.organizationId(), "organizationId");
        validateRequiredId(event.fileId(), "fileId");
        validateRequiredId(event.jobId(), "jobId");


        if (!EventConstants.FILE_UPLOADED.equals(event.eventType())) {
            throw new InvalidEventException("Unsupported event type");
        }


        if (event.schemaVersion() != EventConstants.FILE_UPLOADED_SCHEMA_VERSION) {
            throw new InvalidEventException("Unsupported event schema version: " + event.schemaVersion());
        }

        validateRequiredText(event.correlationId(), "correlationId");
        if (event.correlationId().length() > 100) {
            throw new InvalidEventException("Correlation ID exceeds maximum length");
        }

        validateRequiredText(event.bucket(), "bucket");
        validateRequiredText(event.objectKey(), "objectKey");
        validateRequiredText(event.originalFileName(), "originalFileName");
        validateRequiredText(event.contentType(), "contentType");
        validateRequiredText(event.jobType(), "jobType");

        if (event.jobType().length() > 100) {
            throw new InvalidEventException("Job type exceeds maximum length");
        }

        if (event.fileSize() <= 0) {
            throw new InvalidEventException("File size must be positive");
        }

        if (event.checksum() == null || !SHA256_PATTERN.matcher(event.checksum()).matches()) {
            throw new InvalidEventException("Invalid SHA-256 checksum format");
        }

        if (event.occurredAt() == null) {
            throw new InvalidEventException("Event occurrence timestamp is required");
        }


        String expectedKey = event.fileId().toString();

        if (!expectedKey.equals(record.key())) {
            throw new InvalidEventException("Kafka message key does not match fileId");
        }

        String expectedObjectPrefix = "organizations/" + event.organizationId() + "/files/";

        if (!event.objectKey().startsWith(expectedObjectPrefix)) {
            throw new InvalidEventException("S3 object key does not match organization");
        }
    }


    private void validateRequiredId(UUID value, String fieldName) {
        if (value == null) {
            throw new InvalidEventException(fieldName + " is required");
        }
    }


    private void validateRequiredText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new InvalidEventException(fieldName + " is required");
        }
    }
}
package com.shrinivas.healthcare_file_processing_service.config;

import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Getter
@Component
public class FileProcessingWorkerIdentity {

    private final String workerId;

    public FileProcessingWorkerIdentity(
            @Value("${app.processing.worker.id-prefix:processing-worker}") String workerIdPrefix)
    {
        if (workerIdPrefix == null || workerIdPrefix.isBlank() || workerIdPrefix.length() > 63) {
            throw new IllegalArgumentException("Worker ID prefix must contain 1 to 63 characters");
        }
        this.workerId = workerIdPrefix + "-" + UUID.randomUUID();
    }

}
package com.shrinivas.healthcare_file_processing_service.enums;

public enum FileProcessingTaskStatus {

    PENDING,
    PROCESSING,
    RETRYING,
    COMPLETED,
    FAILED,
    CANCELLED
}
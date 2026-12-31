package com.shrinivas.healthcare_file_processing_service.exception;

import java.util.Objects;

public class PermanentProcessingException extends RuntimeException {

    private final String errorCode;

    public PermanentProcessingException(String errorCode, String message) {
        super(message);

        this.errorCode = Objects.requireNonNull(errorCode, "Error code is required");
    }

    public String getErrorCode() {
        return errorCode;
    }
}
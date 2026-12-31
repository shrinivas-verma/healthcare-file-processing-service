package com.shrinivas.healthcare_file_processing_service.exception;

public class LostTaskOwnershipException extends RuntimeException {

    public LostTaskOwnershipException(String message) {
        super(message);
    }
}
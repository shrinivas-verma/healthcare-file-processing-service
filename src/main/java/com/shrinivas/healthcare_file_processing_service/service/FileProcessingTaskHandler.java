package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.task.TaskExecutionContext;

public interface FileProcessingTaskHandler {

    void process(TaskExecutionContext context) throws Exception;
}
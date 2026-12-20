package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.enums.InboxRegistrationResult;
import com.shrinivas.healthcare_file_processing_service.exception.InvalidEventException;
import com.shrinivas.healthcare_file_processing_service.repository.FileProcessingTaskRepository;
import com.shrinivas.healthcare_file_processing_service.repository.InboxEventRepository;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Service
public class InboxRegistrationService {

    private final InboxEventRepository inboxRepository;

    private final FileProcessingTaskRepository taskRepository;

    private final FileUploadedEventValidator eventValidator;

    private final ObjectMapper objectMapper;

    private final int maxTaskAttempts;


    public InboxRegistrationService(
            InboxEventRepository inboxRepository,
            FileProcessingTaskRepository taskRepository,
            FileUploadedEventValidator eventValidator,
            ObjectMapper objectMapper,

            @Value("${app.processing.task.max-attempts:5}")
            int maxTaskAttempts
    ) {
        if (maxTaskAttempts < 1) {
            throw new IllegalArgumentException("Maximum task attempts must be positive");
        }

        this.inboxRepository = inboxRepository;
        this.taskRepository = taskRepository;
        this.eventValidator = eventValidator;
        this.objectMapper = objectMapper;
        this.maxTaskAttempts = maxTaskAttempts;
    }


    @Transactional(isolation = Isolation.READ_COMMITTED)
    public InboxRegistrationResult register(ConsumerRecord<String, FileUploadedEventPayload> record) {

        // 1. Validate incoming Kafka event
        eventValidator.validate(record);

        // 2. Retrieve event payload
        FileUploadedEventPayload event = record.value();

        // 3. Convert event into JSON for durable storage
        String payloadJson = objectMapper.writeValueAsString(event);

        // 4. Atomically attempt inbox registration. checks for unique eventId.
        int insertedRows = inboxRepository.insertIfAbsent(record, payloadJson);

        // 5. Handle duplicate event IDs
        if (insertedRows == 0) {
            boolean matchingPayload = inboxRepository.hasMatchingPayload(event.eventId(), payloadJson);
            if (!matchingPayload) {
                throw new InvalidEventException("Event ID already exists with a different payload");
            }
            return InboxRegistrationResult.DUPLICATE;
        }


        // 6. Generate internal task ID
        UUID taskId = UUID.randomUUID();

        // 7. Create durable file processing task
        int createdTasks = taskRepository.insertPendingTask(taskId, event, maxTaskAttempts);

        // 8. Ensure exactly one task was created

        if (createdTasks != 1) {
            throw new InvalidEventException("A processing task already exists for jobId=" + event.jobId());
        }

        // 9. Return successful registration result
        return InboxRegistrationResult.REGISTERED;
    }
}












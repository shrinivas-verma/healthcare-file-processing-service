package com.shrinivas.healthcare_file_processing_service.service;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.enums.FileProcessingTaskStatus;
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

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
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
            @Value("${app.processing.task.max-attempts:5}") int maxTaskAttempts)
    {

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

        // 1. Validate the incoming event
        eventValidator.validate(record);


        // 2. Extract payload
        FileUploadedEventPayload event = record.value();


        // 3. Serialize payload for JSONB storage
        String payloadJson = objectMapper.writeValueAsString(event);


        // 4. Register inbox event
        int insertedRows = inboxRepository.insertIfAbsent(
                event.eventId(),
                event.eventType(),
                event.schemaVersion(),
                event.organizationId(),
                event.correlationId(),
                payloadJson,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                OffsetDateTime.ofInstant(event.occurredAt(), ZoneOffset.UTC)
        );


        // 5. Handle duplicate delivery
        if (insertedRows == 0) {
            boolean matchingPayload = inboxRepository.hasMatchingPayload(event.eventId(), payloadJson);
            if (!matchingPayload) {
                throw new InvalidEventException("Event ID already exists with a different payload");
            }
            return InboxRegistrationResult.DUPLICATE;
        }


        // 6. Generate task ID
        UUID taskId = UUID.randomUUID();

        // 7. Register processing task
        int createdTasks = taskRepository.insertPendingTask(
                taskId,
                event.eventId(),
                event.jobId(),
                event.fileId(),
                event.organizationId(),
                event.jobType(),
                FileProcessingTaskStatus.PENDING.name(),
                maxTaskAttempts );

        // 8. Verify task creation
        if (createdTasks != 1) {
            throw new InvalidEventException("A processing task already exists for jobId=" + event.jobId());
        }

        // 9. Successful registration
        return InboxRegistrationResult.REGISTERED;
    }
}











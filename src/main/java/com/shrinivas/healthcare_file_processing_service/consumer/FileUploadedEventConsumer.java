package com.shrinivas.healthcare_file_processing_service.consumer;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;
import com.shrinivas.healthcare_file_processing_service.enums.InboxRegistrationResult;
import com.shrinivas.healthcare_file_processing_service.service.InboxRegistrationService;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FileUploadedEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(FileUploadedEventConsumer.class);

    private final InboxRegistrationService inboxRegistrationService;

    public FileUploadedEventConsumer(InboxRegistrationService inboxRegistrationService) {
        this.inboxRegistrationService = inboxRegistrationService;
    }

    @KafkaListener(topics = "${app.kafka.topics.file-uploaded.name}")
    public void consume(ConsumerRecord<String, FileUploadedEventPayload> record) {

        InboxRegistrationResult result = inboxRegistrationService.register(record);
        FileUploadedEventPayload event = record.value();

        if (result == InboxRegistrationResult.DUPLICATE) {
            log.info("Duplicate file uploaded event ignored. " + "eventId={}, jobId={}, "
                        + "correlationId={}, partition={}, offset={}",
                    event.eventId(),
                    event.jobId(),
                    event.correlationId(),
                    record.partition(),
                    record.offset()
            );
            return;
        }

        log.info("File processing task registered. " + "eventId={}, fileId={}, jobId={}, "
                    + "organizationId={}, correlationId={}, " + "jobType={}, partition={}, offset={}",
                event.eventId(),
                event.fileId(),
                event.jobId(),
                event.organizationId(),
                event.correlationId(),
                event.jobType(),
                record.partition(),
                record.offset()
        );
    }
}













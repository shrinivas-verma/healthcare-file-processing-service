package com.shrinivas.healthcare_file_processing_service.consumer;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FileUploadedEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(
                    FileUploadedEventConsumer.class
            );

    @KafkaListener(
            topics = "${app.kafka.topics.file-uploaded.name}"
    )
    public void consume(
            ConsumerRecord<String, FileUploadedEventPayload> record
    ) {

        FileUploadedEventPayload event = record.value();

        log.info(
                "File uploaded event received. "
                        + "eventId={}, "
                        + "fileId={}, "
                        + "jobId={}, "
                        + "organizationId={}, "
                        + "correlationId={}, "
                        + "jobType={}, "
                        + "key={}, "
                        + "partition={}, "
                        + "offset={}",

                event.eventId(),
                event.fileId(),
                event.jobId(),
                event.organizationId(),
                event.correlationId(),
                event.jobType(),
                record.key(),
                record.partition(),
                record.offset()
        );
    }
}
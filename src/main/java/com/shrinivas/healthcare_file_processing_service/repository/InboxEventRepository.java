package com.shrinivas.healthcare_file_processing_service.repository;

import com.shrinivas.healthcare_file_processing_service.dto.event.FileUploadedEventPayload;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

@Repository
public class InboxEventRepository {

    private final JdbcClient jdbcClient;

    public InboxEventRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }


    public int insertIfAbsent(
            ConsumerRecord<String, FileUploadedEventPayload> record,
            String payloadJson
    ) {

        FileUploadedEventPayload event = record.value();

        String sql = """
                INSERT INTO inbox_event
                (
                    event_id,
                    event_type,
                    schema_version,
                    organization_id,
                    correlation_id,
                    payload,
                    source_topic,
                    source_partition,
                    source_offset,
                    message_key,
                    occurred_at
                )
                VALUES
                (
                    :eventId,
                    :eventType,
                    :schemaVersion,
                    :organizationId,
                    :correlationId,
                    CAST(:payload AS JSONB),
                    :sourceTopic,
                    :sourcePartition,
                    :sourceOffset,
                    :messageKey,
                    :occurredAt
                )
                ON CONFLICT (event_id) DO NOTHING
                """;

        return jdbcClient.sql(sql)

                .param("eventId", event.eventId())

                .param("eventType", event.eventType())

                .param("schemaVersion", event.schemaVersion())

                .param("organizationId", event.organizationId())

                .param("correlationId", event.correlationId())

                .param("payload", payloadJson)

                .param("sourceTopic", record.topic())

                .param("sourcePartition", record.partition())

                .param("sourceOffset", record.offset())

                .param("messageKey", record.key())

                .param("occurredAt", OffsetDateTime.ofInstant(event.occurredAt(), ZoneOffset.UTC))
                .update();
    }


    public boolean hasMatchingPayload(UUID eventId, String payloadJson) {

        String sql = """
                SELECT EXISTS
                (
                    SELECT 1
                    FROM inbox_event
                    WHERE event_id = :eventId
                      AND payload = CAST(:payload AS JSONB)
                )
                """;

        return jdbcClient.sql(sql)

                .param("eventId", eventId)

                .param("payload", payloadJson)

                .query(Boolean.class)

                .single();
    }
}
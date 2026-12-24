package com.shrinivas.healthcare_file_processing_service.repository;

import com.shrinivas.healthcare_file_processing_service.model.InboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.UUID;

@Repository
public interface InboxEventRepository extends JpaRepository<InboxEvent, UUID> {

    @Modifying
    @Query(value = """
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
            """, nativeQuery = true)
    int insertIfAbsent(

            @Param("eventId") UUID eventId,

            @Param("eventType") String eventType,

            @Param("schemaVersion") int schemaVersion,

            @Param("organizationId") UUID organizationId,

            @Param("correlationId") String correlationId,

            @Param("payload") String payload,

            @Param("sourceTopic") String sourceTopic,

            @Param("sourcePartition") int sourcePartition,

            @Param("sourceOffset") long sourceOffset,

            @Param("messageKey") String messageKey,

            @Param("occurredAt") OffsetDateTime occurredAt );


    @Query(value = """
            SELECT EXISTS
            (
                SELECT 1
                FROM inbox_event
                WHERE event_id = :eventId
                  AND payload = CAST(:payload AS JSONB)
            )
            """, nativeQuery = true)
    boolean hasMatchingPayload(

            @Param("eventId") UUID eventId,

            @Param("payload") String payloadJson );
}
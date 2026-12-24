package com.shrinivas.healthcare_file_processing_service.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.AccessLevel;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "inbox_event")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class InboxEvent {

    @Id
    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;


    @Column(name = "event_type", nullable = false, length = 100, updatable = false)
    private String eventType;


    @Column(name = "schema_version", nullable = false, updatable = false)
    private int schemaVersion;


    @Column(name = "organization_id", nullable = false, updatable = false)
    private UUID organizationId;


    @Column(name = "correlation_id", nullable = false, length = 100, updatable = false)
    private String correlationId;


    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", columnDefinition = "jsonb", nullable = false, updatable = false)
    private Map<String, Object> payload;


    @Column(name = "source_topic", nullable = false, length = 249, updatable = false)
    private String sourceTopic;


    @Column(name = "source_partition", nullable = false, updatable = false)
    private int sourcePartition;


    @Column(name = "source_offset", nullable = false, updatable = false)
    private long sourceOffset;


    @Column(name = "message_key", nullable = false, length = 255, updatable = false)
    private String messageKey;


    @Column(name = "occurred_at", nullable = false, updatable = false)
    private Instant occurredAt;


    @Column(name = "received_at", nullable = false, insertable = false, updatable = false)
    private Instant receivedAt;
}
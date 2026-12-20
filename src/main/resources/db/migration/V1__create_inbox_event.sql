CREATE TABLE inbox_event
(
    event_id          UUID PRIMARY KEY,
    event_type        VARCHAR(100) NOT NULL,
    schema_version    INTEGER NOT NULL,

    organization_id   UUID NOT NULL,
    correlation_id    VARCHAR(100) NOT NULL,

    payload           JSONB NOT NULL,

    source_topic      VARCHAR(249) NOT NULL,
    source_partition  INTEGER NOT NULL,
    source_offset     BIGINT NOT NULL,
    message_key       VARCHAR(255) NOT NULL,

    occurred_at       TIMESTAMPTZ NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_inbox_schema_version
        CHECK (schema_version > 0),

    CONSTRAINT chk_inbox_partition
        CHECK (source_partition >= 0),

    CONSTRAINT chk_inbox_offset
        CHECK (source_offset >= 0),

    CONSTRAINT chk_inbox_payload
        CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_inbox_organization_received
    ON inbox_event (organization_id, received_at);
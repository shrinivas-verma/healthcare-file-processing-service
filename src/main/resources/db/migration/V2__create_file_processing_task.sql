CREATE TABLE file_processing_task
(
    id                UUID PRIMARY KEY,

    inbox_event_id    UUID NOT NULL,
    job_id            UUID NOT NULL,
    file_id           UUID NOT NULL,
    organization_id   UUID NOT NULL,
    job_type          VARCHAR(100) NOT NULL,

    status            VARCHAR(30) NOT NULL DEFAULT 'PENDING',

    attempt_count     INTEGER NOT NULL DEFAULT 0,
    max_attempts      INTEGER NOT NULL DEFAULT 5,

    next_attempt_at   TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    locked_by         VARCHAR(100),
    locked_until      TIMESTAMPTZ,
    claim_token       UUID,

    error_code        VARCHAR(100),
    last_error        TEXT,

    started_at        TIMESTAMPTZ,
    completed_at      TIMESTAMPTZ,

    created_at        TIMESTAMPTZ NOT NULL
                                       DEFAULT CURRENT_TIMESTAMP,

    updated_at        TIMESTAMPTZ NOT NULL
                                       DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_task_inbox_event
        FOREIGN KEY (inbox_event_id)
            REFERENCES inbox_event (event_id),

    CONSTRAINT uk_task_inbox_event
        UNIQUE (inbox_event_id),

    CONSTRAINT uk_task_job_id
        UNIQUE (job_id),

    CONSTRAINT chk_task_status
        CHECK (
            status IN (
                       'PENDING',
                       'PROCESSING',
                       'RETRYING',
                       'COMPLETED',
                       'FAILED',
                       'CANCELLED'
                )
            ),

    CONSTRAINT chk_task_attempt_count
        CHECK (attempt_count >= 0),

    CONSTRAINT chk_task_max_attempts
        CHECK (max_attempts > 0)
);

CREATE INDEX idx_task_pending
    ON file_processing_task (next_attempt_at, created_at)
    WHERE status IN ('PENDING', 'RETRYING');

CREATE INDEX idx_task_expired_lease
    ON file_processing_task (locked_until)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_task_organization_created
    ON file_processing_task (organization_id, created_at);
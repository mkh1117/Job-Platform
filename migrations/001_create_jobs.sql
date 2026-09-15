CREATE TABLE jobs (
    id BIGSERIAL PRIMARY KEY,

    type VARCHAR(100) NOT NULL,

    payload JSONB NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'pending',

    priority INTEGER NOT NULL DEFAULT 0,

    attempts INTEGER NOT NULL DEFAULT 0,

    max_attempts INTEGER NOT NULL DEFAULT 3,

    scheduled_at TIMESTAMP NULL,

    started_at TIMESTAMP NULL,

    completed_at TIMESTAMP NULL,

    failed_at TIMESTAMP NULL,

    error TEXT NULL,

    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT jobs_status_check
        CHECK (
            status IN (
                'pending',
                'processing',
                'completed',
                'failed',
                'cancelled'
            )
        )
);

CREATE INDEX idx_jobs_status
    ON jobs(status);

CREATE INDEX idx_jobs_scheduled_at
    ON jobs(scheduled_at);

CREATE INDEX idx_jobs_type
    ON jobs(type);

CREATE INDEX idx_jobs_status_priority
    ON jobs(status, priority DESC);
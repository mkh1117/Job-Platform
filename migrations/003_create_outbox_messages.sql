
CREATE TABLE outbox_messages (
    id BIGSERIAL PRIMARY KEY,

    job_id BIGINT NOT NULL
        REFERENCES jobs(id),

    event_type VARCHAR(100) NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    published_at TIMESTAMPTZ NULL,

    attempts INT NOT NULL DEFAULT 0,

    last_error TEXT NULL
);

CREATE INDEX idx_outbox_unpublished
ON outbox_messages (id)
WHERE published_at IS NULL;
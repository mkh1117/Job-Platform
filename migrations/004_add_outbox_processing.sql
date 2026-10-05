ALTER TABLE outbox_messages
ADD COLUMN processing_at TIMESTAMPTZ NULL;

CREATE INDEX idx_outbox_pending
ON outbox_messages (id)
WHERE published_at IS NULL
  AND processing_at IS NULL;
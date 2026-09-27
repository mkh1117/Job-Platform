ALTER TABLE jobs
ADD COLUMN worker_id VARCHAR(100) NULL,
ADD COLUMN lease_token VARCHAR(100) NULL,
ADD COLUMN lease_until TIMESTAMP NULL;

CREATE INDEX idx_jobs_lease_until
ON jobs(lease_until)
WHERE status = 'processing';
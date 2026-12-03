ALTER TABLE tasks
    ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    ADD COLUMN lease_until TIMESTAMPTZ,
    ADD COLUMN next_retry_at TIMESTAMPTZ;

UPDATE tasks
SET attempts = 1
WHERE status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED');

UPDATE tasks
SET lease_until = CURRENT_TIMESTAMP
WHERE status = 'IN_PROGRESS';

ALTER TABLE tasks
    ADD CONSTRAINT tasks_attempts_limit CHECK (attempts <= max_attempts);

CREATE INDEX idx_tasks_expired_lease
    ON tasks (lease_until, id)
    WHERE status = 'IN_PROGRESS';
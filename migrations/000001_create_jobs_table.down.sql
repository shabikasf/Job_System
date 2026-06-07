CREATE TABLE jobs (
    job_id UUID PRIMARY KEY,
    payload BYTEA NOT NULL,
    state VARCHAR(50) NOT NULL,
    result TEXT,
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
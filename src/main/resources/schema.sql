CREATE TABLE IF NOT EXISTS jobs (
    id VARCHAR(36) PRIMARY KEY,
    request_key VARCHAR(80) NOT NULL UNIQUE,
    trials INT NOT NULL,
    seed BIGINT NOT NULL,
    state VARCHAR(16) NOT NULL,
    attempt INT NOT NULL DEFAULT 0,
    lease_until TIMESTAMP(3),
    probability DOUBLE,
    failure VARCHAR(100),
    created TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3),
    INDEX ready (state, created),
    INDEX expired (state, lease_until)
);

CREATE TABLE IF NOT EXISTS outbox (
    event_id VARCHAR(36) PRIMARY KEY,
    job_id VARCHAR(36) NOT NULL,
    available TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3),
    INDEX due (available)
);

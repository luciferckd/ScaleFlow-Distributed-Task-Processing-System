CREATE TABLE IF NOT EXISTS mcp_task_submissions (
    user_id BIGINT NOT NULL,
    idempotency_key VARBINARY(128) NOT NULL,
    request_hash BINARY(32) NOT NULL,
    task_id BIGINT DEFAULT NULL,
    PRIMARY KEY (user_id, idempotency_key),
    FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS erp_events (
    id           INT UNSIGNED     AUTO_INCREMENT PRIMARY KEY,
    created_at   DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP,
    level        ENUM('INFO','WARNING','ERROR') NOT NULL DEFAULT 'INFO',
    event_type   VARCHAR(60)      NOT NULL,
    description  VARCHAR(255)     NOT NULL,
    username     VARCHAR(80)      DEFAULT NULL,
    extra        JSON             DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 ROW_FORMAT=DYNAMIC;

CREATE INDEX idx_erp_events_created    ON erp_events (created_at);
CREATE INDEX idx_erp_events_event_type ON erp_events (event_type);
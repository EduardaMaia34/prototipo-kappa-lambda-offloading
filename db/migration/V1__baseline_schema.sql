CREATE TABLE IF NOT EXISTS schema_migrations (
                                                 version     VARCHAR(64) PRIMARY KEY,
    description VARCHAR(255) NOT NULL,
    applied_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
    );

BEGIN;

CREATE TABLE IF NOT EXISTS lambda_speed_metrics (
                                                    event_id           VARCHAR(128) PRIMARY KEY,
    device_id          VARCHAR(64)  NOT NULL,
    execution_location VARCHAR(16)  NOT NULL,
    payload_bytes      INTEGER      NOT NULL,
    rolling_avg        DOUBLE PRECISION,
    is_anomaly         BOOLEAN      NOT NULL DEFAULT FALSE,
    processed_ts       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
    );

CREATE TABLE IF NOT EXISTS lambda_batch_aggregates (
                                                       device_id           VARCHAR(64)              NOT NULL,
    execution_location  VARCHAR(16)              NOT NULL,
    window_start        TIMESTAMP WITH TIME ZONE NOT NULL,
                                      event_count         BIGINT                   NOT NULL,
                                      total_payload_bytes BIGINT                   NOT NULL,
                                      avg_sensor_value    DOUBLE PRECISION         NOT NULL,
                                      PRIMARY KEY (device_id, execution_location, window_start)
    );

INSERT INTO schema_migrations (version, description)
VALUES ('V1', 'Esquema base para subir lambda_speed_metrics e lambda_batch_aggregates')
    ON CONFLICT (version) DO NOTHING;

COMMIT;

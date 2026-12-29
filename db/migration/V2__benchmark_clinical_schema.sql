CREATE TABLE IF NOT EXISTS schema_migrations (
                                                 version     VARCHAR(64) PRIMARY KEY,
    description VARCHAR(255) NOT NULL,
    applied_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
    );

BEGIN;

-- 1. Evolui lambda_batch_aggregates para janelas auditáveis e métricas clínicas
ALTER TABLE lambda_batch_aggregates
    ADD COLUMN IF NOT EXISTS run_id             VARCHAR(64) NOT NULL DEFAULT 'baseline',
    ADD COLUMN IF NOT EXISTS patient_id         VARCHAR(64) NOT NULL DEFAULT 'unknown-patient',
    ADD COLUMN IF NOT EXISTS window_end         TIMESTAMP WITH TIME ZONE,
    ADD COLUMN IF NOT EXISTS raw_event_count    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS unique_event_count BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS anomaly_count      BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_spo2_pct       DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS max_temp_c         DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS updated_at         TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW();

-- Preenche campos derivados a partir do schema V1 para evitar nulos na PK
UPDATE lambda_batch_aggregates
SET window_end         = COALESCE(window_end, window_start + INTERVAL '1 hour'),
    raw_event_count    = CASE WHEN raw_event_count = 0 THEN event_count ELSE raw_event_count END,
    unique_event_count = CASE WHEN unique_event_count = 0 THEN event_count ELSE unique_event_count END,
    avg_spo2_pct       = COALESCE(avg_spo2_pct, avg_sensor_value)
WHERE window_end IS NULL;

ALTER TABLE lambda_batch_aggregates
    ALTER COLUMN window_end SET NOT NULL;

ALTER TABLE lambda_batch_aggregates
DROP CONSTRAINT IF EXISTS lambda_batch_aggregates_pkey;

ALTER TABLE lambda_batch_aggregates
    ADD CONSTRAINT lambda_batch_aggregates_pkey
        PRIMARY KEY (run_id, patient_id, device_id, execution_location, window_start, window_end);

CREATE INDEX IF NOT EXISTS idx_batch_run_patient_win
    ON lambda_batch_aggregates (run_id, patient_id, window_start);

-- 2. Evolui lambda_speed_metrics para rastrear rodada, paciente e sinais vitais
ALTER TABLE lambda_speed_metrics
    ADD COLUMN IF NOT EXISTS run_id        VARCHAR(64) NOT NULL DEFAULT 'baseline',
    ADD COLUMN IF NOT EXISTS patient_id    VARCHAR(64) NOT NULL DEFAULT 'unknown-patient',
    ADD COLUMN IF NOT EXISTS spo2_pct      DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS temp_c        DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS hr_bpm        INTEGER,
    ADD COLUMN IF NOT EXISTS alert_reasons TEXT;

CREATE INDEX IF NOT EXISTS idx_speed_run_patient_ts
    ON lambda_speed_metrics (run_id, patient_id, processed_ts);

-- 3. Cria tabela da camada Kappa com o mesmo critério de rodada e triagem
CREATE TABLE IF NOT EXISTS kappa_clinical_metrics (
                                                      run_id             VARCHAR(64) NOT NULL DEFAULT 'baseline',
    event_id           VARCHAR(128) NOT NULL,
    patient_id         VARCHAR(64) NOT NULL,
    device_id          VARCHAR(64) NOT NULL,
    execution_location VARCHAR(16) NOT NULL,
    payload_bytes      INTEGER NOT NULL DEFAULT 0,
    rolling_avg        DOUBLE PRECISION,
    spo2_pct           DOUBLE PRECISION,
    temp_c             DOUBLE PRECISION,
    hr_bpm             INTEGER,
    is_anomaly         BOOLEAN NOT NULL DEFAULT FALSE,
    alert_reasons      TEXT,
    ingest_ts          TIMESTAMP WITH TIME ZONE,
    processed_ts       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, event_id)
    );

CREATE INDEX IF NOT EXISTS idx_kappa_run_patient_ts
    ON kappa_clinical_metrics (run_id, patient_id, processed_ts);

-- 4. View de reconciliação para comparar Batch, Speed e Kappa por rodada e paciente
CREATE OR REPLACE VIEW v_benchmark_reconciliation AS
WITH batch_summary AS (
    SELECT
        run_id,
        patient_id,
        SUM(raw_event_count)    AS batch_raw_events,
        SUM(unique_event_count) AS batch_unique_events,
        SUM(anomaly_count)      AS batch_anomalies,
        AVG(avg_spo2_pct)       AS batch_avg_spo2,
        MAX(max_temp_c)         AS batch_max_temp
    FROM lambda_batch_aggregates
    GROUP BY run_id, patient_id
),
speed_summary AS (
    SELECT
        run_id,
        patient_id,
        COUNT(*)                                  AS speed_rows,
        COUNT(*) FILTER (WHERE is_anomaly = TRUE) AS speed_anomalies,
        AVG(rolling_avg)                          AS speed_avg_rolling
    FROM lambda_speed_metrics
    GROUP BY run_id, patient_id
),
kappa_summary AS (
    SELECT
        run_id,
        patient_id,
        COUNT(*)                                  AS kappa_rows,
        COUNT(*) FILTER (WHERE is_anomaly = TRUE) AS kappa_anomalies,
        AVG(rolling_avg)                          AS kappa_avg_rolling
    FROM kappa_clinical_metrics
    GROUP BY run_id, patient_id
)
SELECT
    COALESCE(b.run_id, s.run_id, k.run_id)             AS run_id,
    COALESCE(b.patient_id, s.patient_id, k.patient_id) AS patient_id,
    b.batch_raw_events,
    b.batch_unique_events,
    b.batch_anomalies,
    s.speed_rows,
    s.speed_anomalies,
    k.kappa_rows,
    k.kappa_anomalies,
    ROUND(b.batch_avg_spo2::numeric, 4)    AS batch_avg_spo2,
    ROUND(s.speed_avg_rolling::numeric, 4) AS speed_avg_rolling,
    ROUND(k.kappa_avg_rolling::numeric, 4) AS kappa_avg_rolling
FROM batch_summary b
         FULL OUTER JOIN speed_summary s USING (run_id, patient_id)
         FULL OUTER JOIN kappa_summary k USING (run_id, patient_id);

INSERT INTO schema_migrations (version, description)
VALUES ('V2', 'Benchmark comparativo entre as 3 camadas, batch / speed / kappa')
    ON CONFLICT (version) DO NOTHING;

COMMIT;

BEGIN;

-- Garantia prévia: chave primária composta não aceita NULL
DELETE FROM lambda_speed_metrics
WHERE run_id IS NULL OR event_id IS NULL;

-- Substitui a PK simples em (event_id) por (run_id, event_id) para isolar replays por rodada
ALTER TABLE lambda_speed_metrics
DROP CONSTRAINT lambda_speed_metrics_pkey;

ALTER TABLE lambda_speed_metrics
    ADD CONSTRAINT lambda_speed_metrics_pkey PRIMARY KEY (run_id, event_id);

-- Índice auxiliar para consultas por event_id fora do escopo de run_id
CREATE INDEX IF NOT EXISTS idx_lambda_speed_event_id
    ON lambda_speed_metrics (event_id);

COMMIT;

-- JobCompass - base de restitution (executee au premier demarrage du conteneur)
CREATE TABLE IF NOT EXISTS recommendations (
    id               BIGSERIAL PRIMARY KEY,
    candidate_id     TEXT NOT NULL,
    job_id           TEXT NOT NULL,
    rank             INT  NOT NULL,
    score            DOUBLE PRECISION,
    model            TEXT NOT NULL,          -- als | popularity_recent (cold start)
    trigger_event_id TEXT,                   -- evenement Kafka qui a declenche la prediction
    event_time       TIMESTAMP,
    kafka_timestamp  TIMESTAMP,
    prediction_time  TIMESTAMP NOT NULL,
    batch_id         BIGINT NOT NULL         -- micro-batch Spark (idempotence a la reprise)
);
CREATE INDEX IF NOT EXISTS idx_reco_candidate ON recommendations (candidate_id, prediction_time DESC);
CREATE INDEX IF NOT EXISTS idx_reco_batch ON recommendations (batch_id);

-- Delai observe par micro-batch : arrivee dans Kafka -> ecriture en base
CREATE OR REPLACE VIEW stream_latency AS
SELECT batch_id,
       COUNT(*)                     AS nb_recommandations,
       COUNT(DISTINCT candidate_id) AS nb_candidats,
       MIN(prediction_time)         AS prediction_time,
       ROUND(AVG(EXTRACT(EPOCH FROM (prediction_time - kafka_timestamp)))::numeric, 2) AS delai_moyen_s,
       ROUND(MAX(EXTRACT(EPOCH FROM (prediction_time - kafka_timestamp)))::numeric, 2) AS delai_max_s
FROM recommendations
GROUP BY batch_id;

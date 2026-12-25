-- How often publishing this job to Redis has failed in a row. Drives the
-- publisher's backoff; last_error holds the reason.
ALTER TABLE dispatch_jobs ADD COLUMN publish_failures int NOT NULL DEFAULT 0;

-- One row per dispatch decision, written in the same transaction as the offer.
-- Repeated "no rider" attempts are thinned out (see Engine.record).
CREATE TABLE dispatch_attempts (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id         uuid NOT NULL REFERENCES orders(id),
    outcome          text NOT NULL,
    retry            int NOT NULL,               -- fruitless attempts before this one
    radius_km        double precision NOT NULL,
    candidates_total int NOT NULL,
    candidates       jsonb NOT NULL,             -- nearest first, with the result for each
    rider_id         uuid,
    offer_id         uuid,
    offer_expires_at timestamptz,
    since_ready_ms   bigint NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX dispatch_attempts_order ON dispatch_attempts (order_id, id);
CREATE INDEX dispatch_attempts_created ON dispatch_attempts (created_at);

-- Run once on an existing aggregation schema with the old worker stopped.
BEGIN;

ALTER TABLE aggregation.datastream_configuration
    ADD COLUMN checkpoint TIMESTAMPTZ CHECK (isfinite(checkpoint));

UPDATE aggregation.datastream_configuration
SET checkpoint = (SELECT watermark FROM aggregation.service_state)
WHERE initialized;

COMMIT;

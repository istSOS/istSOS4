-- Run once on an existing aggregation schema before deploying the timezone-aware API and worker.
BEGIN;

ALTER TABLE aggregation.datastream_configuration
    ADD COLUMN "bucket_timezone" TEXT;

COMMIT;

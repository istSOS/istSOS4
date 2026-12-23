-- Run as a database administrator after installing the istSOS4 schema.
BEGIN;
SET LOCAL ROLE administrator;

CREATE OR REPLACE FUNCTION sensorthings.reject_virtual_observation_write()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    virtual_target boolean;
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT EXISTS (
            SELECT 1
            FROM (SELECT DISTINCT datastream_id FROM inserted_observations) AS targets
            JOIN sensorthings."Datastream" AS stream ON stream.id = targets.datastream_id
            WHERE jsonb_typeof(stream.properties) = 'object' AND stream.properties ? 'virtual'
        ) INTO virtual_target;
    ELSE
        SELECT EXISTS (
            SELECT 1 FROM sensorthings."Datastream" AS stream
            WHERE stream.id = NEW.datastream_id
              AND jsonb_typeof(stream.properties) = 'object' AND stream.properties ? 'virtual'
        ) INTO virtual_target;
    END IF;

    IF virtual_target THEN
        RAISE check_violation USING
            MESSAGE = 'Virtual observations are read-only.',
            CONSTRAINT = 'observation_physical_datastream';
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION sensorthings.reject_virtual_observation_write() FROM PUBLIC;

DROP TRIGGER IF EXISTS observation_physical_datastream_insert ON sensorthings."Observation";
CREATE TRIGGER observation_physical_datastream_insert
    AFTER INSERT ON sensorthings."Observation"
    REFERENCING NEW TABLE AS inserted_observations
    FOR EACH STATEMENT EXECUTE FUNCTION sensorthings.reject_virtual_observation_write();

DROP TRIGGER IF EXISTS observation_physical_datastream_update ON sensorthings."Observation";
CREATE TRIGGER observation_physical_datastream_update
    BEFORE UPDATE OF datastream_id ON sensorthings."Observation"
    FOR EACH ROW WHEN (OLD.datastream_id IS DISTINCT FROM NEW.datastream_id)
    EXECUTE FUNCTION sensorthings.reject_virtual_observation_write();

COMMIT;

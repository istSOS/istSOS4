BEGIN;

DO $migration$
BEGIN
    IF to_regclass('sensorthings."Datastream_traveltime"') IS NOT NULL THEN
        EXECUTE 'DROP FUNCTION IF EXISTS public."@iot.selfLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."Thing@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."Sensor@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."ObservedProperty@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."Observations@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."Commit@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP FUNCTION IF EXISTS public."Network@iot.navigationLink"(sensorthings."Datastream_traveltime")';
        EXECUTE 'DROP VIEW sensorthings."Datastream_traveltime"';
    END IF;
END;
$migration$;

ALTER TABLE sensorthings."Datastream"
    ALTER COLUMN "observationType" TYPE TEXT;

DO $migration$
BEGIN
    IF to_regclass('sensorthings_history."Datastream"') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE sensorthings_history."Datastream" ALTER COLUMN "observationType" TYPE TEXT';
        EXECUTE 'CREATE VIEW sensorthings."Datastream_traveltime" AS SELECT * FROM sensorthings."Datastream" UNION SELECT * FROM sensorthings_history."Datastream"';
        EXECUTE 'ALTER VIEW sensorthings."Datastream_traveltime" OWNER TO "administrator"';
        EXECUTE 'GRANT ALL PRIVILEGES ON TABLE sensorthings."Datastream_traveltime" TO "administrator"';

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."@iot.selfLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')';
            $function$ LANGUAGE SQL
        $sql$;

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."Thing@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')/Thing';
            $function$ LANGUAGE SQL
        $sql$;

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."Sensor@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')/Sensor';
            $function$ LANGUAGE SQL
        $sql$;

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."ObservedProperty@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')/ObservedProperty';
            $function$ LANGUAGE SQL
        $sql$;

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."Observations@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')/Observations';
            $function$ LANGUAGE SQL
        $sql$;

        EXECUTE $sql$
            CREATE OR REPLACE FUNCTION public."Commit@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                SELECT '/Datastreams(' || $1.id || ')/Commit(' || $1.commit_id || ')';
            $function$ LANGUAGE SQL
        $sql$;

        IF COALESCE(current_setting('custom.network', true), 'false')::boolean THEN
            EXECUTE $sql$
                CREATE OR REPLACE FUNCTION public."Network@iot.navigationLink"(sensorthings."Datastream_traveltime") RETURNS text AS $function$
                    SELECT '/Datastreams(' || $1.id || ')/Network';
                $function$ LANGUAGE SQL
            $sql$;
        END IF;

        IF COALESCE(current_setting('custom.authorization', true), 'false')::boolean THEN
            EXECUTE 'ALTER VIEW sensorthings."Datastream_traveltime" SET (security_invoker = on)';
            EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE sensorthings."Datastream_traveltime" TO "user"';
            EXECUTE 'GRANT SELECT ON TABLE sensorthings."Datastream_traveltime" TO "guest", "sensor", "qc"';
        END IF;
    END IF;
END;
$migration$;

COMMIT;

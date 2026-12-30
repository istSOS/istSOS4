#!/bin/sh
set -eu

: "${POSTGRES_USER:?POSTGRES_USER must be set}"
: "${POSTGRES_DB:?POSTGRES_DB must be set}"
export PGPASSWORD="${POSTGRES_PASSWORD:-}"

psql_exec() {
    psql --no-psqlrc --set ON_ERROR_STOP=1 \
        --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" "$@"
}

psql_exec <<'SQL'
BEGIN;
SELECT pg_advisory_xact_lock(1347637315, 1);
CREATE TABLE IF NOT EXISTS public.istsos_schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);
COMMIT;
SQL

for migration in /usr/local/share/istsos4/migrations/[0-9][0-9][0-9]_*.sql; do
    [ -f "$migration" ] || continue
    version=${migration##*/}
    version=${version%.sql}

    psql_exec \
        --set "migration_file=$migration" \
        --set "migration_version=$version" <<'SQL'
BEGIN;
SELECT pg_advisory_xact_lock(1347637315, 1);
SELECT EXISTS (
    SELECT 1
    FROM public.istsos_schema_migrations
    WHERE version = :'migration_version'
) AS applied \gset

\if :applied
ROLLBACK;
\else
    SELECT :'migration_version' = '001_aggregation' AS is_aggregation_baseline \gset
    \if :is_aggregation_baseline
        SELECT
            bool_and(to_regclass('aggregation.' || table_name) IS NOT NULL) AS complete,
            bool_and(to_regclass('aggregation.' || table_name) IS NULL) AS empty
        FROM unnest(ARRAY[
            'datastream_configuration',
            'service_state',
            'observations_10min',
            'observations_1hour',
            'observations_1day',
            'observations_7days',
            'observations_1month',
            'observations_1year'
        ]) AS tables(table_name) \gset
        \if :complete
            INSERT INTO public.istsos_schema_migrations (version)
            VALUES (:'migration_version');
            COMMIT;
        \elif :empty
            \i :migration_file
            INSERT INTO public.istsos_schema_migrations (version)
            VALUES (:'migration_version');
            COMMIT;
        \else
            ROLLBACK;
            \echo 'ERROR: partial aggregation schema found; refusing to alter it.'
            \quit 3
        \endif
    \else
        \i :migration_file
        INSERT INTO public.istsos_schema_migrations (version)
        VALUES (:'migration_version');
        COMMIT;
    \endif
\endif
SQL
done

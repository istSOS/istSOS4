-- Copyright 2025 SUPSI
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- =============================================================================
-- istSOS4 aggregation service: database schema
--
-- Installed by the database image as 15_init_aggregation.sql, after
-- istsos_schema.sql, istsos_auth.sql and istsos_schema_versioning.sql.
-- To install it by hand on an existing instance, run it once as superuser;
-- the aggregation schema must not exist yet.
-- The whole script runs in one transaction: on any error nothing is created.
-- =============================================================================

BEGIN;

CREATE SCHEMA aggregation AUTHORIZATION "administrator";

SET ROLE "administrator";

-- -----------------------------------------------------------------------------
-- Configuration: at most one row per source Datastream.
-- -----------------------------------------------------------------------------
CREATE TABLE aggregation.datastream_configuration (
    "id" BIGSERIAL PRIMARY KEY,
    "datastream_id" BIGINT NOT NULL UNIQUE
        REFERENCES sensorthings."Datastream"(id) ON DELETE CASCADE,
    "enabled" BOOLEAN NOT NULL DEFAULT TRUE,
    -- sampled: continuous series; event: series of events (e.g. tipping-bucket rain gauge).
    "mode" VARCHAR(10) NOT NULL DEFAULT 'sampled'
        CHECK ("mode" IN ('sampled', 'event')),
    -- event only: Datastream of the same station whose last observation limits the calculation.
    "reference_datastream_id" BIGINT
        REFERENCES sensorthings."Datastream"(id) ON DELETE RESTRICT,
    "ignore_quality" BOOLEAN NOT NULL DEFAULT FALSE,
    "min_input_quality" SMALLINT NOT NULL
        CHECK ("min_input_quality" BETWEEN 0 AND 3),
    -- When set, replaces the computed result_quality mask of every aggregate.
    "force_quality" BIGINT CHECK ("force_quality" >= 0),
    -- sampled only; NULL disables the check.
    "min_coverage" DOUBLE PRECISION
        CHECK ("min_coverage" > 0 AND "min_coverage" <= 1),
    -- sampled only, in sampling steps; NULL disables the check.
    "max_consecutive_missing" INT CHECK ("max_consecutive_missing" >= 0),
    "boundary_mode" VARCHAR(20) NOT NULL DEFAULT 'right_closed'
        CHECK ("boundary_mode" IN ('right_closed', 'left_closed')),
    -- Instant returned by the API as phenomenonTime: right = bucket end, left = bucket start.
    "label" VARCHAR(5) NOT NULL DEFAULT 'right'
        CHECK ("label" IN ('right', 'left')),
    -- Fixed offset (no daylight saving) used to align all buckets.
    "utc_offset_minutes" SMALLINT NOT NULL DEFAULT 60
        CHECK ("utc_offset_minutes" BETWEEN -840 AND 840),
    -- NULL start_time: start of the Datastream phenomenonTime. NULL end_time: no limit.
    "start_time" TIMESTAMPTZ CHECK (isfinite("start_time")),
    "end_time" TIMESTAMPTZ CHECK (isfinite("end_time")),
    -- Sentinel values treated as missing data; '{}' = none.
    "missing_values" DOUBLE PRECISION[] NOT NULL DEFAULT '{-999.9}',
    -- Set by the service after the first complete calculation of this Datastream.
    "initialized" BOOLEAN NOT NULL DEFAULT FALSE,
    -- Set by the service: watermark of the last cycle in which this Datastream
    -- succeeded. NULL: use the global watermark (aggregation.service_state).
    "watermark" TIMESTAMPTZ,
    CONSTRAINT configuration_event_reference
        CHECK (("mode" = 'event') = ("reference_datastream_id" IS NOT NULL)),
    CONSTRAINT configuration_reference_not_self
        CHECK ("reference_datastream_id" <> "datastream_id"),
    CONSTRAINT configuration_event_without_completeness
        CHECK ("mode" = 'sampled'
            OR ("min_coverage" IS NULL AND "max_consecutive_missing" IS NULL)),
    CONSTRAINT configuration_time_range
        CHECK ("start_time" IS NULL OR "end_time" IS NULL OR "start_time" < "end_time"),
    -- One-dimensional, no NULL elements, finite values (NaN is greater than Infinity).
    CONSTRAINT configuration_missing_values
        CHECK (COALESCE(array_ndims("missing_values"), 1) = 1
            AND array_position("missing_values", NULL) IS NULL
            AND 'Infinity'::DOUBLE PRECISION > ALL ("missing_values")
            AND '-Infinity'::DOUBLE PRECISION < ALL ("missing_values"))
);

-- -----------------------------------------------------------------------------
-- Service state: one single row holding the global systemTime watermark.
-- NULL until the first successful cycle.
-- -----------------------------------------------------------------------------
CREATE TABLE aggregation.service_state (
    "id" BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK ("id"),
    "watermark" TIMESTAMPTZ CHECK (isfinite("watermark"))
);

INSERT INTO aggregation.service_state DEFAULT VALUES;

-- -----------------------------------------------------------------------------
-- Results: one table per interval, one row per Datastream and bucket.
-- All intervals are calculated from the source observations.
-- -----------------------------------------------------------------------------
DO $results$
DECLARE
    table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'observations_10min', 'observations_1hour', 'observations_1day',
        'observations_7days', 'observations_1month', 'observations_1year'
    ] LOOP
        EXECUTE format($ddl$
            CREATE TABLE aggregation.%1$I (
                "datastream_id" BIGINT NOT NULL
                    REFERENCES sensorthings."Datastream"(id) ON DELETE CASCADE,
                "bucket_start" TIMESTAMPTZ NOT NULL CHECK (isfinite("bucket_start")),
                "bucket_end" TIMESTAMPTZ NOT NULL CHECK (isfinite("bucket_end")),
                "evaluated_until" TIMESTAMPTZ NOT NULL CHECK (isfinite("evaluated_until")),
                "count_total" BIGINT NOT NULL,
                "count_numeric" BIGINT NOT NULL,
                "count_accepted" BIGINT NOT NULL,
                -- Statistic count: NULL together with the other statistics.
                "count_value" BIGINT,
                "sum_value" DOUBLE PRECISION,
                "min_value" DOUBLE PRECISION,
                "max_value" DOUBLE PRECISION,
                "avg_value" DOUBLE PRECISION,
                -- NULL for event series.
                "expected_count" BIGINT CHECK ("expected_count" >= 0),
                "coverage" DOUBLE PRECISION,
                "max_gap" BIGINT CHECK ("max_gap" >= 0),
                -- Pairs: data + constraint_count automatic checks + human review.
                "result_quality" BIGINT NOT NULL,
                "constraint_count" SMALLINT NOT NULL
                    CHECK ("constraint_count" BETWEEN 0 AND 29),
                -- Time of each row's write (not of the transaction); API resultTime.
                "calculated_at" TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                    CHECK (isfinite("calculated_at")),
                PRIMARY KEY ("datastream_id", "bucket_start"),
                CONSTRAINT %1$s_bucket_duration
                    CHECK ("bucket_end" > "bucket_start"),
                CONSTRAINT %1$s_evaluated_until
                    CHECK ("evaluated_until" BETWEEN "bucket_start" AND "bucket_end"),
                CONSTRAINT %1$s_counts
                    CHECK (0 <= "count_accepted"
                        AND "count_accepted" <= "count_numeric"
                        AND "count_numeric" <= "count_total"),
                -- All NULL (insufficient or rejected data), all 0 (empty event bucket),
                -- or all present and computed on the accepted observations.
                CONSTRAINT %1$s_statistics CHECK (
                    ("count_value" IS NULL AND "sum_value" IS NULL AND "min_value" IS NULL
                        AND "max_value" IS NULL AND "avg_value" IS NULL)
                    OR ("count_value" = 0 AND "count_accepted" = 0
                        AND "sum_value" = 0 AND "min_value" = 0
                        AND "max_value" = 0 AND "avg_value" = 0)
                    OR ("count_value" > 0 AND "count_value" = "count_accepted"
                        AND "sum_value" IS NOT NULL AND "min_value" IS NOT NULL
                        AND "max_value" IS NOT NULL AND "avg_value" IS NOT NULL)
                ),
                -- Finite values (NaN is greater than Infinity, so it is rejected too).
                CONSTRAINT %1$s_finite CHECK (
                    "sum_value" > '-Infinity' AND "sum_value" < 'Infinity'
                    AND "min_value" > '-Infinity' AND "min_value" < 'Infinity'
                    AND "max_value" > '-Infinity' AND "max_value" < 'Infinity'
                    AND "avg_value" > '-Infinity' AND "avg_value" < 'Infinity'
                ),
                CONSTRAINT %1$s_min_max CHECK ("min_value" <= "max_value"),
                CONSTRAINT %1$s_coverage CHECK (
                    CASE WHEN "expected_count" IS NULL OR "expected_count" = 0
                        THEN "coverage" IS NULL
                        ELSE "coverage" IS NOT NULL AND "coverage" >= 0
                            AND "coverage" < 'Infinity'
                    END
                ),
                CONSTRAINT %1$s_result_quality CHECK (
                    "result_quality" >= 0
                    AND ("result_quality" >> (2 * ("constraint_count" + 2))) = 0
                )
            )
        $ddl$, table_name);

        -- With label = right the API filters phenomenonTime on the bucket end.
        EXECUTE format(
            'CREATE INDEX %1$s_datastream_bucket_end ON aggregation.%1$I ("datastream_id", "bucket_end")',
            table_name
        );
    END LOOP;
END
$results$;

-- -----------------------------------------------------------------------------
-- Index for the incremental reads of the service (observations changed after
-- the watermark, filtered on lower(systemTimeValidity)); the column exists only
-- with versioning.
-- -----------------------------------------------------------------------------
DO $index$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'sensorthings' AND table_name = 'Observation'
          AND column_name = 'systemTimeValidity'
    ) THEN
        CREATE INDEX IF NOT EXISTS "idx_observation_datastream_system_time"
        ON sensorthings."Observation" ("datastream_id", lower("systemTimeValidity"));
    END IF;
END
$index$;

RESET ROLE;

-- -----------------------------------------------------------------------------
-- Read access to the results for the API roles, when authorization is enabled
-- (the roles exist only in that case). Configuration and service state stay
-- reserved to the administrator, who owns the schema.
-- -----------------------------------------------------------------------------
DO $grants$
DECLARE
    role_name TEXT;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['user', 'guest', 'sensor'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA aggregation TO %I', role_name);
            EXECUTE format(
                'GRANT SELECT ON aggregation.observations_10min, aggregation.observations_1hour, '
                'aggregation.observations_1day, aggregation.observations_7days, '
                'aggregation.observations_1month, aggregation.observations_1year TO %I',
                role_name
            );
        END IF;
    END LOOP;
END
$grants$;

COMMIT;

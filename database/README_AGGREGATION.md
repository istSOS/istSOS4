# Aggregation schema

`istsos_aggregation.sql` creates the `aggregation` schema used by the aggregation
service (`aggregation/service/`). The database image loads it automatically as
`15_init_aggregation.sql`, after `istsos_schema.sql`, `istsos_auth.sql` and
`istsos_schema_versioning.sql` (`database/Dockerfile`).

On an existing database it can be installed by hand, once, as superuser; the
`aggregation` schema must not exist yet:

```bash
docker exec -i istsos4-database psql -U postgres -d istsos < database/istsos_aggregation.sql
```

The script runs in one transaction: on any error nothing is created.

### Upgrade an existing aggregation schema

Back up the database, stop the aggregation worker and any manual aggregation
commands, then run `database/migrate_aggregation_checkpoints.sql` once as the
schema owner or a superuser. For example, from PowerShell in the repository
root, with the database container running:

```powershell
Get-Content -Raw database\migrate_aggregation_checkpoints.sql | docker exec -i istsos4-database sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

The migration copies the existing global watermark to initialized
configurations. If no watermark exists, those configurations perform a first
run again. Uninitialized configurations always perform a first run. The script
is transactional and intentionally fails if already applied. Deploy the new
API and worker only after migrating; do not run the old worker after migrating.
Rebuild and restart the API and worker images afterward. New databases already
include the column and must not run this migration.

The script contains:

1. the `datastream_configuration` table (settings per Datastream);
2. the `service_state` table (global watermark of the service);
3. six result tables, one per interval;
4. an index on `sensorthings."Observation"` for the incremental reads of the service;
5. read grants on the result tables for the API roles.

## Table `datastream_configuration`

At most one row per aggregated Datastream. Managed through the `/Aggregations` API
(administrators only):

| Request | Effect |
| --- | --- |
| `POST /Aggregations` | Creates the configuration of a Datastream |
| `GET /Aggregations`, `GET /Aggregations(id)` | Read the configurations |
| `PATCH /Aggregations(id)` | Changes only `enabled` |
| `DELETE /Aggregations(id)` | Deletes only the configuration; the results stay |

Configurations are not edited: to change one, delete it and create it again. The
new configuration starts with `initialized = false` and the service recalculates
the Datastream from the start.

### Columns

- **`id`**: generated key, used in `/Aggregations(id)`.
- **`datastream_id`**: source Datastream, unique. Deleting the Datastream deletes
  its configuration and its results (`ON DELETE CASCADE`).
- **`enabled`** (default `true`): with `false` the service skips the Datastream and
  its results stay readable (e.g. a dismissed station). Enabled again, it continues
  from the current watermark: changes made while it was disabled are not seen.
- **`mode`** (default `sampled`):
  - `sampled`: continuous series. Needs a `samplingFrequency` (fixed ISO 8601
    duration, e.g. `PT10M`) in the Datastream properties, used for the expected
    number of observations;
  - `event`: series of events (e.g. tipping-bucket rain gauge). Buckets without
    events are filled with 0 up to the last observation of the reference Datastream.
- **`reference_datastream_id`**: required with `event`, forbidden with `sampled`;
  must differ from `datastream_id`. A Datastream used as reference cannot be deleted
  (`ON DELETE RESTRICT`).
- **`ignore_quality`** (default `false`): with `true` every numeric observation is
  accepted, whatever its `resultQuality`.
- **`min_input_quality`** (required, 0-3): lowest quality level of an accepted
  observation.
- **`force_quality`**: when set, replaces the computed quality mask of every
  aggregate. It must fit the mask of the Datastream (checked by the API).
- **`min_coverage`** (`sampled` only, `(0, 1]`): minimum ratio of accepted to expected
  observations; NULL disables the check.
- **`max_consecutive_missing`** (`sampled` only, `>= 0`): longest gap allowed, in
  sampling steps; NULL disables the check.
- **`boundary_mode`** (default `right_closed`): `right_closed` = `(start, end]`,
  `left_closed` = `[start, end)`.
- **`label`** (default `right`): instant returned by the API as `phenomenonTime`,
  bucket end (`right`) or start (`left`).
- **`utc_offset_minutes`** (default 60, from -840 to 840): fixed offset (no daylight
  saving) used to align days, weeks (Monday), months and years, and to format the
  times returned by the API.
- **`start_time`**, **`end_time`**: optional limits of the aggregated period. NULL
  `start_time` = first observation of the Datastream; NULL `end_time` = no limit.
- **`missing_values`** (default `{-999.9}`): sentinel values treated as missing data;
  `{}` = none. One-dimensional, no NULL, finite values.
- **`initialized`** (default `false`): set by the service after the first complete
  calculation of the Datastream; read-only in the API.
- **`checkpoint`**: last cycle successfully committed for this Datastream; set
  atomically with its results. NULL requires a first run. It is internal and
  not part of the `/Aggregations` response.

## Table `service_state`

One single row with the global **`watermark`**: the database time (truncated to the
second) at the start of the last successful cycle, NULL before the first one. At
every cycle the service saves a new global watermark only if every Datastream
succeeded. Incremental processing instead uses each Datastream's own
`checkpoint`, so failures do not hold back the others. The global watermark
is retained for compatibility and for resuming a re-enabled configuration.

## Result tables

| Table | Interval |
| --- | --- |
| `observations_10min` | `PT10M` |
| `observations_1hour` | `PT1H` |
| `observations_1day` | `P1D` |
| `observations_7days` | `P7D` (from Monday) |
| `observations_1month` | `P1M` |
| `observations_1year` | `P1Y` |

All intervals are calculated from the source observations. One row per Datastream
and bucket (primary key `datastream_id, bucket_start`), written with an upsert.
Read through `GET /Datastreams(id)/Aggregates?$func=...&$interval=...`.

A `sampled` Datastream skips the intervals not longer than its
`samplingFrequency`, since each bucket would hold at most one value: a 10-minute
series starts at `PT1H`, an hourly series at `P1D`, while 1- or 5-minute series
get every interval. Months and years are always calculated, and `event` series
keep every interval. The API answers 400 for a skipped interval.

- **`bucket_start`**, **`bucket_end`**: bounds of the bucket.
- **`evaluated_until`**: instant up to which the bucket was evaluated; lower than
  `bucket_end` while the bucket is still being filled (`open` in the API).
- **`count_total`**: observations in the bucket.
- **`count_numeric`**: of these, numeric and not in `missing_values`.
- **`count_accepted`**: of these, with sufficient quality.
- **`count_value`**, **`sum_value`**, **`min_value`**, **`max_value`**,
  **`avg_value`**: statistics of the accepted values. Three states only:
  - all NULL: the bucket does not meet the constraints (the API returns -999.9);
  - all 0: event bucket without events;
  - all present, with `count_value = count_accepted > 0`.
- **`expected_count`**, **`coverage`**, **`max_gap`**: completeness of a `sampled`
  bucket (expected observations, accepted/expected ratio, longest gap in sampling
  steps); NULL for `event`.
- **`result_quality`**: quality mask of the aggregate, in pairs of bits: data
  (`11` computed, `10` filled with 0, `00` no valid data), one pair per automatic
  check of the Datastream (the worst value of the accepted observations), human review
  (`00`). Replaced by `force_quality` when set.
- **`constraint_count`**: number of automatic checks of the Datastream when the row
  was written; the mask fits `constraint_count + 2` pairs.
- **`calculated_at`**: time the row was written (`resultTime` in the API).

Besides the primary key, each table has an index on `(datastream_id, bucket_end)`.

## Index on `sensorthings."Observation"`

`idx_observation_datastream_system_time` on
`(datastream_id, lower("systemTimeValidity"))` serves the incremental reads of the
service (observations changed after the watermark). It is created only when
versioning is enabled, the only case in which `systemTimeValidity` exists.
Without versioning the service reads a `phenomenonTime` window again, served by
the existing index `idx_observation_datastream_id_phtime`.

## Permissions

The schema belongs to `administrator`. When authorization is enabled, the roles
`user`, `guest` and `sensor` can read the result tables; the configuration and the
service state stay reserved to the administrator.

## Maintenance

`python -m service.configure` (run from `aggregation/`, with `AGGREGATION_DB_DSN`)
does what the API does not:

- `list`: watermark, configurations and number of result rows per interval;
- `remove --datastream-id N [--with-results]`: deletes the configuration and,
  optionally, its results. Use `--with-results` before creating the configuration
  again after a change of `utc_offset_minutes` or `boundary_mode`, which moves every
  bucket;
- `reset --datastream-id N ... | --datastreams NAME,... [--watermark]`: deletes the
  results of the Datastreams and sets `initialized = false` (the next cycle
  recalculates them); with `--watermark` also clears the watermark.

`python -m service.recompute` recalculates a period of some Datastreams (for
example past months and years after a historical QC) without a reset: see
`aggregation/README.md`.

# istSOS4 aggregation service

The service calculates aggregates (count, sum, min, max, avg) of istSOS4
Datastreams over six intervals: 10 minutes, 1 hour, 1 day, 7 days, 1 month and
1 year. It runs on its own, next to the API, and repeats a cycle on a fixed
schedule, a cron expression (by default `3-59/10 * * * *`: every 10 minutes
at minute 3, 10:03, 10:13, ...).

- **Reads** observations and Datastream metadata through the istSOS4 API
  (`istsos4-client`).
- **Writes** results directly to the `aggregation` schema of the database
  (`psycopg` 3).
- **Configuration** per Datastream in `aggregation.datastream_configuration`,
  managed through the `/Aggregations` API.
- **Results** read through `GET /Datastreams(id)/Aggregates`.

The schema is created by `database/istsos_aggregation.sql`, described in
`database/README_AGGREGATION.md`.

## Changes since the previous cycle

`VERSIONING` (the same variable as the API) tells the service how to find the
observations changed since the previous watermark:

- **with versioning** (`VERSIONING=1`): the observations whose current version
  was written after the watermark (`lower(systemTimeValidity)`). New, late and
  corrected values of any age are seen.
- **without versioning** (`VERSIONING=0`, default): `systemTimeValidity` does
  not exist, so the observations with `phenomenonTime` in a window before the
  previous watermark are read again and their buckets recalculated. The window
  is `AGGREGATION_LOOKBACK` (default `PT6H`) at every cycle and
  `AGGREGATION_DAILY_LOOKBACK` (default `P7D`) at the first cycle of each day,
  in the UTC offset of the configuration. Older changes need
  `service.recompute` (or `configure reset`). Deleted observations are not
  detected in either mode.

The service logs the mode at startup.

## Layout

```
aggregation/
  Dockerfile           image of the service (python -m service.service)
  requirements.txt     istsos4-client, psycopg[binary], croniter
  service/
    service.py         schedule and loop; entry point of the container
    cycle.py           one cycle: plan, read, calculate, write, watermark
    planning.py        which buckets a cycle recomputes (pure functions)
    calculation.py     statistics and quality of one bucket (pure functions)
    buckets.py         bucket alignment for the six intervals
    quality.py         resultQuality bitmasks
    source.py          reads from the istSOS4 API
    store.py           reads and writes the aggregation schema
    settings.py        environment variables and API client
    run.py             command: one cycle by hand, or a test run
    configure.py       command: list, remove, reset
    recompute.py       command: recalculate a period of some Datastreams
    simulate.py        command: fake live observations (development only)
tests/aggregation/     tests of the service
```

`planning.py`, `calculation.py`, `buckets.py` and `quality.py` do not touch the
API or the database, so most of the logic is tested without either.

## The cycle

`run_cycle` (`cycle.py`) runs one cycle:

1. **Lock.** A writing cycle takes a PostgreSQL advisory lock
   (`Store.try_lock`). If another process holds it (the service, a manual run),
   the cycle is skipped. A `test_only` cycle writes nothing and takes no lock.
2. **Watermark.** The new watermark is the database time truncated to the
   second (`Store.database_now`); the previous one is read from
   `aggregation.service_state`.
3. **Configurations.** The enabled configurations are read, then the
   transaction is closed: each Datastream is processed on its own.
4. **Each Datastream** (`process_datastream`):
   - reads `samplingFrequency` and the number of `constraints` from the
     Datastream properties (`Source.datastream_info`);
   - for an event series, finds the last observation of the reference Datastream,
     which limits the calculation;
   - **plans** the buckets: every bucket of the domain on the first run
     (`plan_initial`), otherwise only what changed (`plan_datastream`, with the
     observations changed since the previous watermark, the existing rows and,
     for event series, the latest bucket written);
   - **calculates** the planned buckets of every interval together
     (`compute_plan`): `read_windows` groups the buckets that start within the
     longest bucket of the group (at least 7 days, `READ_SPAN`), so a year bucket
     reads its year once for all six intervals; each bucket is calculated with
     `calculate_bucket`;
   - **writes** the results with an upsert in batches of 2000 rows
     (`WRITE_BATCH`) and, after a first run, marks the Datastream `initialized`
     in the same transaction; then commits.
   An error stops only that Datastream; the others go on.
5. **End.** Only if every Datastream succeeded the new watermark is saved.
   Otherwise it stays where it was and the next cycle covers the same changes
   again; the upsert makes the repetition harmless. A Datastream initialized in
   that cycle continues from the previous watermark instead of repeating its
   first run (only without any saved watermark, on the very first cycle, every
   Datastream repeats it).

### Planning rules (`planning.py`)

Sampled series, after the first run:

- **10 minutes, 1 hour, 1 day, 7 days:** buckets holding the observations changed
  since the previous watermark, plus the buckets that closed since then;
- **1 month:** the current month once a day, plus the previous month while it is
  not final;
- **1 year:** the current year once a month, plus the previous year while it is
  not final.

"Once a day / a month" is read from `calculated_at` of the current row, in the
configured offset. Past months and years are not recalculated after a change
(for example a historical QC): use `service.recompute`.

Event series: nothing is evaluated after the last observation of the reference
Datastream (the limit). Buckets from the end of the latest final bucket (the
frontier, `Store.frontiers`) up to the limit are written, buckets without events
filled with 0. The bucket holding the limit is provisional (`evaluated_until` =
limit) and is recomputed until the reference passes its end: at every cycle for
10 minutes to 7 days, once a day for the month and once a month for the year
(`open_scheduled_buckets`, `scheduled_due`).

The evaluation limit (`evaluation_limit`) is the watermark, limited by
`end_time` and, for event series, by the reference.

### Calculation (`calculation.py`)

Each observation is classified (`classify`):

- **missing:** not numeric, NULL, or one of `missing_values`;
- **rejected:** numeric, but quality below `min_input_quality` (unless
  `ignore_quality`);
- **accepted:** used by the statistics.

`calculate_bucket` then fills the counters (`count_total`, `count_numeric`,
`count_accepted`) and:

- **sampled:** expected observations from `samplingFrequency` (slots
  `bucket_start + k * step`, up to `until` for a bucket still in progress),
  coverage and longest gap. If `min_coverage` or `max_consecutive_missing` are not
  met, the statistics are NULL. A bucket without observations gives no row.
- **event:** a bucket without accepted events is 0, with data state "filled".

The quality mask of the aggregate (`quality.build_mask`) has the data pair
(`11` computed, `10` filled with 0, `00` no valid data), the worst value of each
automatic check over the accepted observations, and `00` for human review.
`force_quality` replaces it.

Bucket bounds follow `boundary_mode` (`right_closed` = `(start, end]`, the
default) and the fixed `utc_offset_minutes` (`buckets.py`). The domain starts at
`start_time` or, if it is not set, at the first observation.

### Reading from the API (`source.py`)

The worker pins `istsos4-client==0.5.0` from PyPI and uses
`Client.iter(Observation, parent="Datastreams(id)", ...)` for physical and virtual
observations, including virtual event references. The client handles login,
deserialization and all server-provided continuation links. The reader
preserves distinct intervals even when they share an ID or a start timestamp.

- Physical windows filter on `phenomenonTime`. With `VERSIONING=1`, physical
  change detection filters on `lower(systemTimeValidity)` in
  `(previous watermark, watermark]`.
- Virtual windows and edge cutoffs use `lower(phenomenonTime)` because bucket
  assignment uses the interval start. Virtual change detection uses
  phenomenon-time lookback even with `VERSIONING=1`.

### Writing (`store.py`)

The `Store` never commits on its own: the cycle decides the transactions (the
results of each Datastream, then the watermark). `upsert_results` writes on
`(datastream_id, bucket_start)` and sets `calculated_at` to the write time of
each row.

Set `properties.samplingFrequency` on the virtual target for sampled aggregation.
For one-minute and ten-minute inputs aligned over a full hour, with a one-minute
nominal frequency and all six numeric rows accepted, the unchanged calculation
gives `countTotal=60`, `countNumeric=6`, `countAccepted=6`, `expectedCount=60`
and coverage `0.1`. Numeric results with null quality still follow the existing
quality floor and `ignoreQuality` rules. Contributing streams need compatible
quality encoding conventions for the decoded masks to be meaningful.

Before writing a job, the store compares its starting virtual definitions
with the current JSON under Datastream share locks held through the write
transaction. The existing store connection must be able to take that lock on
the writer database. An edit discards the affected calculation and normal
scheduling retries it. Page reads remain live and an edit followed by an
identical revert can escape this check.

Live definition edits leave historic stored aggregates in place. Use
`python -m service.recompute --datastream-id ID --from DATE --to DATE` for
affected historical periods, or the existing reset and rebuild workflow when
old buckets must be removed. In a sampled stream a recompute that finds an
entirely empty bucket has no replacement row to upsert. The first scheduled
cycle initializes enabled jobs whose initialized flag is still false.

Persisted results follow target Datastream permissions. They may convey or
reproduce restricted source values visible to the worker. The live source and
virtual Observation RLS checks still govern live API reads. Direct SQL access
to aggregate tables remains outside this integration.

## Running

### Service

In development the service runs in `dev_docker-compose.yml`, built from
`aggregation/Dockerfile`, in the istSOS4 network: it reaches the API at
`http://api:5000<SUBPATH><VERSION>` and the database at `database:5432`.

Upgrade the API before the worker. If the worker reaches the API through a
different origin than public clients, set `INTERNAL_HOSTNAME=http://api:5000`
in the Compose environment, substituting the worker URL's scheme, host and
port. The API generates absolute top-level continuations under that origin
for matching requests. Keep the version and any deployment prefix in
`AGGREGATION_API_URL`. Nested `$expand` continuations use the public origin.
[Public proxy and internal API configuration](../docs/mkdocs/docs/tutorial/install.md#internal-pagination-urls)

| Variable | Default | Meaning |
| --- | --- | --- |
| `AGGREGATION_API_URL` | | API root including the version |
| `AGGREGATION_API_AUTH` | 1 if a username is set | With 1, log in to the API |
| `AGGREGATION_API_USERNAME`, `AGGREGATION_API_PASSWORD` | | API credentials |
| `AGGREGATION_DB_DSN` | | Database connection (the password can come from `PGPASSWORD`) |
| `AGGREGATION_SCHEDULE` | `3-59/10 * * * *` | Cron expression of the cycles (five fields; hour fields in the container timezone, UTC unless `TZ` is set) |
| `AGGREGATION_RUN_ON_STARTUP` | 0 | With 1, also run one cycle as soon as the service starts |
| `AGGREGATION_PAGE_SIZE` | 1000 | Observations per API request |
| `AGGREGATION_LOG_LEVEL` | INFO | Log level |
| `VERSIONING` | 0 | 1 when istSOS4 has versioning (same variable as the API) |
| `AGGREGATION_LOOKBACK` | `PT6H` | Phenomenon-time window read again at each cycle for virtual streams and for physical streams without versioning |
| `AGGREGATION_DAILY_LOOKBACK` | `P7D` | Phenomenon-time window for the first cycle of the day, at least as long as `AGGREGATION_LOOKBACK` |

Behaviour of the loop (`service.py`):

- each cycle opens a new API client and database connection;
- a failed cycle is only logged;
- if a cycle lasts longer than the interval, the missed times are skipped;
- `SIGTERM` stops the service after the current cycle.

### Commands

From `aggregation/`, with the same variables (outside Docker the API URL is the
public one, e.g. `http://localhost:8018/istsos4/v1.1`):

```bash
python -m service.run --test-only --datastream-id 7 --show 3   # calculate without writing
python -m service.run                                          # one real cycle

python -m service.configure list                               # watermark, configurations, rows
python -m service.configure remove --datastream-id 7 --with-results
python -m service.configure reset --datastream-id 7 12 [--watermark]
python -m service.configure reset --datastreams Ta_CAR,WT_BOL_PTC

python -m service.recompute --datastreams Ta_CAR,WT_BOL_PTC --interval P1M P1Y
python -m service.recompute --datastream-id 7 --from 2025-01-01 --to 2025-12-31
python -m service.recompute --all --test-only --show 3

python -m service.simulate --sampled 7 --event 17              # development only
```

- `run --test-only` reads and calculates everything but writes nothing;
  `--datastream-id` needs `--test-only`, because the watermark is global.
- `configure remove` deletes the configuration and, with `--with-results`, its
  results.
- `configure reset` deletes the results and sets `initialized = false`, so the next
  cycle recalculates the Datastreams from the start. It takes ids
  (`--datastream-id`), names (`--datastreams`, separated by spaces or commas) or
  both, and changes nothing if one of them is unknown or has no configuration.
- `recompute` recalculates, with an upsert, every bucket that overlaps
  `[--from, --to)` (see below).
- `simulate` writes fake observations through the API every 10 minutes, to watch
  the service at work. Use it only on a development instance.

### Manual recalculation

`python -m service.recompute` recalculates a period of some Datastreams
without touching the watermark or the `initialized` flags, for example the past
months and years after a historical QC:

- Datastreams: `--datastream-id` (ids), `--datastreams` (names, separated by
  spaces or commas), both, or `--all` (every enabled configuration). A name not
  found or a Datastream without configuration is logged and left out.
- Period: every bucket that overlaps `[--from, --to)` is recalculated as a
  whole. A date is a whole day in the UTC offset of the configuration (`--to`
  included); a date and time without offset is in that offset too. Without
  `--from` the period starts at the domain start, without `--to` it ends at the
  saved watermark. Buckets are never evaluated past the saved watermark.
- Intervals: `--interval`, by default those the cycle calculates for each
  Datastream; an interval it skips (not longer than the samplingFrequency) is
  an error for that Datastream.
- A Datastream not yet initialized is skipped: the next cycle calculates it.
- Each Datastream takes the cycle lock, waiting while a cycle is running, and
  is committed on its own, so the service keeps running between two of them.
  `--test-only` writes nothing and takes no lock.

It runs with the image and the variables of the service. With the service
running, inside its container (on the node where it runs):

```bash
docker exec -it $(docker ps -q -f name=istsos_aggregation) \
  python -m service.recompute --datastreams Ta_CAR,WT_BOL_PTC --interval P1M P1Y
```

With the service stopped, a one-off container with the same image, variables
and network (an overlay network must be `attachable`):

```bash
docker run --rm --network <network> --env-file aggregation.env <image> \
  python -m service.recompute --all --from 2025-01-01
```

## Tests

From the root of the repository:

```bash
pip install -r aggregation/requirements.txt pytest
AGGREGATION_SERVICE_TEST_DSN="host=localhost port=<port> dbname=istsos user=<user> password=<password>" \
python -m pytest tests/aggregation
```

`tests/aggregation/conftest.py` puts `aggregation/` on the path. The database
tests (`test_store.py`, `test_configure.py`) need an istSOS4 database with the
aggregation schema: they run in transactions that are rolled back, and are
skipped without `AGGREGATION_SERVICE_TEST_DSN`. The other tests use fakes of the
API and of the database.

The API tests are separate: `tests/unit/test_aggregates.py`,
`tests/unit/test_aggregation_configuration.py` and
`tests/integration/test_aggregation_configuration.py` (the last one needs
`AGGREGATION_TEST_DSN`, a server where it can create disposable databases).

## Conventions

- No names starting with `_` (dunder methods excepted).
- Every module starts with a docstring that says what it is for, and every
  function has a short docstring.
- Code, comments and messages in English.

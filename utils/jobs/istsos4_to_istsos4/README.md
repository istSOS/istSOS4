# istsos4_to_istsos4

Copies data between two istSOS4 instances, through
[istsos4-client](https://github.com/istSOS/istSOS4-client), in two modes:

- default: copies the Datastreams with their Things, Locations, Sensors,
  ObservedProperties and Networks. An entity whose name already exists in the
  target is reused, not duplicated;
- `--observations`: copies the observations into Datastreams that already
  exist in the target.

Run the default mode first, then `--observations`.

Each instance may run with or without authorization (`AUTHORIZATION`) and
networks (`NETWORK`): the script finds out by itself. Credentials given for an
instance without authorization are ignored; network filters given for an
instance without networks are ignored with a warning.

## Requirements

- Docker;
- network access to the source and target instances;
- with `--observations`: target datastreams already existing in istSOS4.

### Users

What the script needs depends on how each instance runs:

- without authorization (`AUTHORIZATION=0`): anyone can do everything. The
  script needs no login; credentials, if given, are ignored;
- with authorization (`AUTHORIZATION=1`): the script logs in with the given
  credentials and can do only what the user's role allows;
- with authorization and `ANONYMOUS_VIEWER=1`: anyone can read without
  logging in, but writing still needs a login.

So, on instances with authorization:

- source: credentials of any user that can read the datastreams to copy. They
  can be left empty only if the source has `ANONYMOUS_VIEWER=1`;
- target, default mode: credentials of a user that can create entities, e.g.
  `administrator`;
- target, `--observations`: credentials of a user that can insert
  observations, e.g. `obs_manager` or `administrator`. Every insert carries a
  commit message, so a `sensor` user is refused ("Sensor cannot provide commit
  message").

The target always needs credentials: an anonymous user cannot write.

Run every command below from this directory:

```bash
cd utils/jobs/istsos4_to_istsos4
cp .env.example .env
```

`.env` holds credentials, stays local (ignored by git) and is never copied into
the image.

## Configuration

Fill in `.env`:

```dotenv
ISTSOS4_FROM_URL=https://source.example/v1.1
ISTSOS4_FROM_USER=source-user
ISTSOS4_FROM_PASSWORD=source-password
NETWORK_FROM=
DATASTREAMS_FROM=
TIMESTAMP_START_FROM=
TIMESTAMP_END_FROM=

ISTSOS4_TO_URL=http://localhost:8019/v4/v1.1
ISTSOS4_TO_USER=target-user
ISTSOS4_TO_PASSWORD=target-password
NETWORK_TO=
DATASTREAMS_TO=

IMPORT_NODATA=true
NODATA_VALUE=-999.9

PAGE_SIZE=10000
```

The filters are optional:

- `NETWORK_FROM`: only datastreams of this source network;
- `DATASTREAMS_FROM`: comma-separated source datastream names;
- `TIMESTAMP_START_FROM` (only `--observations`): inclusive ISO 8601 lower bound;
- `TIMESTAMP_END_FROM` (only `--observations`): inclusive ISO 8601 upper bound;
- `NETWORK_TO`: network in which to look for the target datastreams. In the
  default mode the copied datastreams go into this network (created if
  missing); when empty they keep their source network. Required when the
  target has networks and the source does not;
- `DATASTREAMS_TO`: comma-separated target datastream names, paired by
  position with `DATASTREAMS_FROM`. When empty, target names equal the source
  names;
- `IMPORT_NODATA`: `true` (default) also imports "no data" observations,
  `false` drops them;
- `NODATA_VALUE`: sentinel value to drop (default `-999.9`, compared
  numerically), only used when `IMPORT_NODATA=false`.
- `PAGE_SIZE` (only `--observations`): rows per read request, on both
  instances (default `10000`). The server default (`TOP_VALUE`, usually 100)
  makes long copies slow; lower it if the source times out on big pages.

To copy datastreams whose names differ between the two instances:

```dotenv
DATASTREAMS_FROM=source_temperature,source_rain
DATASTREAMS_TO=target_temperature,target_rain
```

Both lists must contain the same number of names.

Writing to istSOS4 needs no tuning: the client splits every bulk into requests
that stay below the target database's parameter limit.

With empty timestamps every observation is read. The migration processes
observations in blocks the size of one insert and, per block, runs a single
duplicate check that skips `phenomenonTime` values already in the target.

## Commit messages

On a target with authorization or versioning, istSOS4 records one commit per
created entity. Set its message with `--commit-message` (default
`Copy from istSOS4`); every entity gets its own:
`execution time <run time>, <commit-message>, source <source URL>, <entity type> <name>`,
e.g. `execution time 2026-12-14T12:30:00+01:00, Copy from istSOS4,
source https://source.example/v1.1, Thing SASSALTO`.

With `--observations` every insert block gets its own:
`execution time <run time>, <commit-message>, source <source URL>, datastream <target name> from <first phenomenonTime> to <last phenomenonTime>`
(UTC; for intervals, their start).

## Build

```bash
docker build -t istsos4-to-istsos4:local .
```

## Run

Copy the entities (`ISTSOS4_TO_USER` must be able to create them, e.g.
`administrator`):

```bash
docker run --rm \
  --network host \
  --env-file .env \
  istsos4-to-istsos4:local
```

Then copy the observations: arguments after the image name go to the script.
On a target with authorization the user must be able to insert observations
(see [Requirements](#requirements)):

```bash
docker run --rm \
  --network host \
  --env-file .env \
  istsos4-to-istsos4:local --observations
```

## Logs

The `logging` module prints timestamp and level. Set the verbosity with
`LOG_LEVEL` (`DEBUG`, `INFO` by default, `WARNING`, `ERROR`). At `DEBUG` level it
also shows HTTP request details and authentication events (token refresh,
re-login after a `401`, splitting of an oversized bulk).

## Networking

On Linux, `--network host` lets the container reach services configured as
`localhost`, for example `http://localhost:8019`.

On Docker Desktop use `host.docker.internal` in the URLs instead of
`localhost`; `--network host` can then be dropped.

## Running without Docker

The script reads `.env` from its own directory by itself; variables already
set in the shell take precedence over `.env`.

Copy the entities (`ISTSOS4_TO_USER` must be able to create them, e.g.
`administrator`):

```bash
python3 istsos4_to_istsos4.py
```

Then copy the observations. On a target with authorization the user must be
able to insert observations (see [Requirements](#requirements)):

```bash
python3 istsos4_to_istsos4.py --observations
```

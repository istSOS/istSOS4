# istSOS4 Database

The database follows the SensorThings API (STA) standard data model.

Additionally, other SOS-specific metadata may be considered as an extension.

### Database versioning

You can enable or disable database versioning by setting the **VERSIONING** environment variable in the `.env` file.

For more information about the database versioning, refer to the [Database Versioning Documentation](https://github.com/istSOS/istsos4/blob/traveltime/database/README_VERSIONING.md)

### Aggregation configurations

The administrator `/Aggregations` API manages one configuration
per source Datastream. It replaces `/AggregationJobs`; it does not create or
modify derived Datastreams. PATCH supports all editable
settings, and DELETE removes only the configuration. See the
[aggregation schema](README_AGGREGATION.md#table-datastream_configuration)
for the fields.

New database images install the aggregation schema automatically: `database/Dockerfile`
loads `istsos_aggregation.sql` (tables, constraints and watermark are described in
[README_AGGREGATION.md](README_AGGREGATION.md)).
Existing databases are not migrated: rebuild them from the image. All six intervals are
predefined. The configuration table is
available with or without versioning and with duplicate names allowed.

The table `aggregation.datastream_configuration` has a unique, non-null
`datastream_id` foreign key to `sensorthings."Datastream"`, with
`ON DELETE CASCADE`. It is owned by `administrator` and is not included in
SensorThings system-time versioning. The required `min_input_quality` has no
default; nullable processing overrides are left for the future worker to resolve.

All tables, including Observation, are plain PostgreSQL tables. Time bucketing uses the core
`date_bin()` where SQL needs it. The legacy SQL aggregation procedures
(`functions.sql`) have been removed. The result
schema creates six shared tables for 10 minutes, one hour,
one day, seven days, one calendar month and one calendar year. See the
[aggregation schema](README_AGGREGATION.md#result-tables) for columns and
constraints. Calculation and refresh are performed by the Python worker;
there are no automatic aggregation jobs or retention policies; results are read through `GET /Datastreams(id)/Aggregates`.
    
### Database dummy data

You can enable or disable the addition of dummy data by setting **DUMMY_DATA** environment variable in the `.env` file.

You can enable or disable the cleaning by setting **CLEAR_DATA** environment variable in the `.env` file.

For more information about the database dummy data, refer to the [Database Dummy Data Documentation](https://github.com/istSOS/istsos4/blob/traveltime/dummy_data/README.md)

### Connect to database in DBeaver

To create a new database connection in DBeaver using PostgreSQL as the driver, use the following settings:

- **Host**: 127.0.0.1
- **Port**: 45432
- **Database**: istsos (controlled by the **POSTGRES_DB** variable in the `.env` file)
- **Username**: admin (controlled by the **POSTGRES_USER** variable in the `.env` file)
- **Password**: admin (controlled by the **POSTGRES_PASSWORD** variable in the `.env` file)

### Aggregation processing state

`aggregation.processing_state` stores the latest run status per configuration,
including errors, timestamps, consecutive failures and a durable processing checkpoint.
It is a normal table, managed by the Python service and exposed read-only via
`/Aggregations(id)/ProcessingState`. A trigger creates the state row of each
new configuration. Configuration deletion cascades to
its state. See the [aggregation schema](README_AGGREGATION.md#table-processing_state).

`istsos_aggregation.sql` also installs a privileged, read-only safe system-time
watermark function for late-commit handling. The service performs pandas calculations, transactional bucket/cursor
updates and versioned historical change detection; see the
[worker guide](../aggregation/README.md).

## Virtual Datastream observation guard

The development database image uses PostgreSQL 18 with PostGIS 3.6. Its initialization scripts install the Observation guard automatically. An existing PostgreSQL/PostGIS instance can install the guard as the database administrator:

```sh
psql -X -v ON_ERROR_STOP=1 "$ISTSOS_DATABASE_DSN" -f database/istsos_virtual_observation_guard.sql
```

Before enabling virtual definitions, audit reserved keys and any existing observations owned by marked Datastreams:

```sql
SELECT d.id, EXISTS (
    SELECT FROM sensorthings."Observation" o WHERE o.datastream_id = d.id
) AS contains_observations
FROM sensorthings."Datastream" d
WHERE jsonb_typeof(d.properties) = 'object' AND d.properties ? 'virtual';
```

Review every hit before rollout. An earlier installation could use the same key for unrelated properties. Resolve such collisions or move conflicting data through the normal administrative workflow first. The installer leaves all existing records in place. It requires the existing `administrator` database role and runs transactionally. Re-running it replaces just the guard objects. Coordinate the short DDL lock with ingestion and finish upgrading API writers before creating virtual definitions. Keep PostgreSQL sequence values above IDs used by the database and IDs retained in virtual configuration JSON when restoring data or assigning IDs manually.

Verify an ordinary physical insert and an attempted insert or reassignment to a disposable virtual stream. A virtual write is rejected with SQLSTATE `23514`, constraint `observation_physical_datastream`. PostgreSQL's existing COPY restrictions on RLS-protected tables still apply. The guard works with the existing versioning triggers and rolls back a rejected batch together with its history changes.

To remove just the guard during a coordinated rollback, first stop or disable writes that could reach virtual targets. Run the following as an administrator:

```sql
BEGIN;
DROP TRIGGER IF EXISTS observation_physical_datastream_insert ON sensorthings."Observation";
DROP TRIGGER IF EXISTS observation_physical_datastream_update ON sensorthings."Observation";
DROP FUNCTION IF EXISTS sensorthings.reject_virtual_observation_write();
COMMIT;
```

This removes only the guard. The Datastream JSON and data remain in the database. An older API has no virtual-read or classification semantics, so assess client access and write permissions before switching traffic back. The released Compose database image tag remains an independently published artifact. Build the updated Dockerfile for development and new deployments, or install the guard separately on existing PostgreSQL/PostGIS deployments.

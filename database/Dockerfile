FROM timescale/timescaledb-ha:pg18-ts2.31
COPY ./istsos_schema.sql /docker-entrypoint-initdb.d/11_init_db_istsos_schema.sql
COPY ./istsos_auth.sql /docker-entrypoint-initdb.d/12_init_auth.sql
COPY ./istsos_schema_versioning.sql /docker-entrypoint-initdb.d/13_init_db_istsos_schema_versioning.sql
COPY ./migrations/ /usr/local/share/istsos4/migrations/
COPY ./migrate.sh /usr/local/bin/istsos4-migrate
COPY ./init_migrations.sh /docker-entrypoint-initdb.d/15_init_aggregation.sh
RUN chmod +x /usr/local/bin/istsos4-migrate /docker-entrypoint-initdb.d/15_init_aggregation.sh

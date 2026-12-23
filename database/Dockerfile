FROM postgis/postgis:18-3.6
COPY ./istsos_schema.sql /docker-entrypoint-initdb.d/11_init_db_istsos_schema.sql
COPY ./istsos_auth.sql /docker-entrypoint-initdb.d/12_init_auth.sql
COPY ./istsos_schema_versioning.sql /docker-entrypoint-initdb.d/13_init_db_istsos_schema_versioning.sql
COPY ./istsos_aggregation.sql /docker-entrypoint-initdb.d/15_init_aggregation.sql
COPY ./istsos_virtual_observation_guard.sql /docker-entrypoint-initdb.d/16_init_virtual_observation_guard.sql

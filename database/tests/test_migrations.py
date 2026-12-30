import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "dev_docker-compose.yml")]
SENTINEL = "migration-upgrade-sentinel"


def compose(*args: str) -> str:
    result = subprocess.run(
        [*COMPOSE, *args],
        check=True,
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    return result.stdout.strip()


def sql(query: str) -> str:
    return compose(
        "exec",
        "-T",
        "database",
        "sh",
        "-ec",
        'psql -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
        "sh",
        query,
    )


def test_existing_database_upgrade_preserves_data_and_is_idempotent() -> None:
    if os.environ.get("ISTSOS_MIGRATION_TEST_ALLOW_DESTRUCTIVE") != "1":
        raise SystemExit(
            "Set ISTSOS_MIGRATION_TEST_ALLOW_DESTRUCTIVE=1 only for a disposable database."
        )

    initial_state = sql(
        "SELECT count(*) = 1 FROM public.istsos_schema_migrations "
        "WHERE version = '001_aggregation';"
    )
    assert initial_state == "t"

    sql(
        "DELETE FROM sensorthings.\"Thing\" WHERE name = "
        f"'{SENTINEL}'; "
        "INSERT INTO sensorthings.\"Thing\" (name, description) "
        f"VALUES ('{SENTINEL}', 'migration test'); "
        "DROP SCHEMA IF EXISTS aggregation CASCADE; "
        "DELETE FROM public.istsos_schema_migrations "
        "WHERE version = '001_aggregation';"
    )

    compose("run", "--rm", "--no-deps", "database-migrate")
    compose("run", "--rm", "--no-deps", "database-migrate")

    result = sql(
        "SELECT "
        "EXISTS (SELECT 1 FROM sensorthings.\"Thing\" "
        f"WHERE name = '{SENTINEL}') "
        "AND (SELECT count(*) = 8 FROM pg_tables "
        "WHERE schemaname = 'aggregation') "
        "AND (SELECT count(*) = 1 FROM public.istsos_schema_migrations "
        "WHERE version = '001_aggregation');"
    )
    assert result == "t"

    sql(
        "DELETE FROM sensorthings.\"Thing\" "
        f"WHERE name = '{SENTINEL}';"
    )


if __name__ == "__main__":
    test_existing_database_upgrade_preserves_data_and_is_idempotent()

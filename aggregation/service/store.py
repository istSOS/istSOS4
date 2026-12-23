# Copyright 2025 SUPSI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Database access.

Reads configurations and state, writes results in the aggregation schema
(psycopg 3). The Store never commits on its own: the caller decides the
transactions (in the cycle: results per Datastream, watermark only when every
Datastream succeeded). The only exception is the cycle lock (try_lock and
unlock), a session advisory lock that ends its own short transaction.
"""

from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from service.buckets import INTERVALS, TABLES
from service.calculation import BucketResult
from service.planning import RowInfo

RESULT_COLUMNS = (
    "bucket_start",
    "bucket_end",
    "evaluated_until",
    "count_total",
    "count_numeric",
    "count_accepted",
    "count_value",
    "sum_value",
    "min_value",
    "max_value",
    "avg_value",
    "expected_count",
    "coverage",
    "max_gap",
    "result_quality",
    "constraint_count",
)

# Advisory lock key shared by every process running a writing cycle.
CYCLE_LOCK_KEY = 1095190354


@dataclass(frozen=True)
class Configuration:
    """One row of aggregation.datastream_configuration."""

    id: int
    datastream_id: int
    enabled: bool
    mode: str
    reference_datastream_id: int | None
    ignore_quality: bool
    min_input_quality: int
    force_quality: int | None
    min_coverage: float | None
    max_consecutive_missing: int | None
    boundary_mode: str
    label: str
    utc_offset_minutes: int
    start_time: datetime | None
    end_time: datetime | None
    missing_values: tuple[float, ...]
    initialized: bool

    @classmethod
    def from_row(cls, row: dict) -> "Configuration":
        """Configuration from a database row."""
        values = dict(row)
        values["missing_values"] = tuple(values["missing_values"] or ())
        return cls(**values)


def result_table(interval: str) -> sql.Identifier:
    """Qualified name of the result table of an interval."""
    if interval not in TABLES:
        raise ValueError(f"Unknown interval {interval!r}")
    return sql.Identifier("aggregation", TABLES[interval])


class Store:
    """Database access on one psycopg connection (no autocommit)."""

    def __init__(self, connection: psycopg.Connection):
        """connection: psycopg connection with autocommit disabled."""
        self.connection = connection

    @classmethod
    def connect(cls, dsn: str) -> "Store":
        """Open a connection from a DSN."""
        return cls(
            psycopg.connect(dsn, row_factory=dict_row, autocommit=False)
        )

    def close(self) -> None:
        """Close the connection."""
        self.connection.close()

    def commit(self) -> None:
        """Commit the current transaction."""
        self.connection.commit()

    def rollback(self) -> None:
        """Undo the current transaction."""
        self.connection.rollback()

    def try_lock(self) -> bool:
        """Take the cycle lock without waiting; False if another process holds it.

        Session lock: it survives commits and is released by unlock or when the
        connection closes.
        """
        locked = self.query_rows(
            "SELECT pg_try_advisory_lock(%s) AS locked", (CYCLE_LOCK_KEY,)
        )[0]["locked"]
        self.connection.commit()
        return locked

    def unlock(self) -> None:
        """Release the cycle lock."""
        self.connection.rollback()
        self.query_rows(
            "SELECT pg_advisory_unlock(%s) AS unlocked", (CYCLE_LOCK_KEY,)
        )
        self.connection.commit()

    def query_rows(self, query, params=()) -> list[dict]:
        """Run a query and return its rows as dictionaries."""
        with self.connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()

    # --- reading ---------------------------------------------------------------

    def database_now(self) -> datetime:
        """Database time truncated to the second, used as the cycle watermark."""
        return self.query_rows(
            "SELECT date_trunc('second', clock_timestamp()) AS now"
        )[0]["now"]

    def enabled_configurations(self) -> list[Configuration]:
        """Enabled configurations, by Datastream id."""
        rows = self.query_rows(
            "SELECT * FROM aggregation.datastream_configuration WHERE enabled ORDER BY datastream_id"
        )
        return [Configuration.from_row(row) for row in rows]

    def all_configurations(self) -> list[Configuration]:
        """All configurations, enabled or not, by Datastream id."""
        rows = self.query_rows(
            "SELECT * FROM aggregation.datastream_configuration ORDER BY datastream_id"
        )
        return [Configuration.from_row(row) for row in rows]

    def configuration(self, datastream_id: int) -> Configuration | None:
        """Configuration of one Datastream, or None."""
        rows = self.query_rows(
            "SELECT * FROM aggregation.datastream_configuration WHERE datastream_id = %s",
            (datastream_id,),
        )
        return Configuration.from_row(rows[0]) if rows else None

    def datastream_ids(self, names) -> dict:
        """{name: id} of the Datastreams with these names (unknown names are left out)."""
        rows = self.query_rows(
            'SELECT name, id FROM sensorthings."Datastream" WHERE name = ANY(%s)',
            (list(names),),
        )
        return {row["name"]: row["id"] for row in rows}

    def watermark(self) -> datetime | None:
        """Saved global watermark (None before the first successful cycle)."""
        return self.query_rows(
            "SELECT watermark FROM aggregation.service_state"
        )[0]["watermark"]

    def row_info(self, datastream_id: int, keys) -> dict:
        """{(interval, bucket_start): RowInfo} for the existing rows among keys."""
        found = {}
        for interval, bucket_start in keys:
            rows = self.query_rows(
                sql.SQL(
                    "SELECT bucket_end, evaluated_until, calculated_at FROM {} "
                    "WHERE datastream_id = %s AND bucket_start = %s"
                ).format(result_table(interval)),
                (datastream_id, bucket_start),
            )
            if rows:
                found[(interval, bucket_start)] = RowInfo(**rows[0])
        return found

    def frontiers(self, datastream_id: int) -> dict:
        """{interval: end of the latest final bucket}, None where no bucket is final.

        Provisional buckets (evaluated_until < bucket_end) do not count: the
        cycle recomputes them until they are final.
        """
        result = {}
        for interval in INTERVALS:
            rows = self.query_rows(
                sql.SQL(
                    "SELECT max(bucket_end) AS frontier FROM {} "
                    "WHERE datastream_id = %s AND evaluated_until = bucket_end"
                ).format(result_table(interval)),
                (datastream_id,),
            )
            result[interval] = rows[0]["frontier"]
        return result

    def result_counts(self, datastream_id: int) -> dict:
        """{interval: result rows} of one Datastream."""
        counts = {}
        for interval in INTERVALS:
            rows = self.query_rows(
                sql.SQL(
                    "SELECT count(*) AS n FROM {} WHERE datastream_id = %s"
                ).format(result_table(interval)),
                (datastream_id,),
            )
            counts[interval] = rows[0]["n"]
        return counts

    # --- writing ---------------------------------------------------------------

    def upsert_results(
        self, datastream_id: int, interval: str, results: list[BucketResult]
    ) -> int:
        """Insert or replace result rows; calculated_at is the write time of each row."""
        if not results:
            return 0
        columns = ("datastream_id",) + RESULT_COLUMNS
        updates = sql.SQL(", ").join(
            sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(column))
            for column in RESULT_COLUMNS
            if column != "bucket_start"
        )
        query = sql.SQL(
            "INSERT INTO {table} ({columns}) VALUES ({values}) "
            "ON CONFLICT (datastream_id, bucket_start) DO UPDATE SET {updates}, "
            "calculated_at = clock_timestamp()"
        ).format(
            table=result_table(interval),
            columns=sql.SQL(", ").join(map(sql.Identifier, columns)),
            values=sql.SQL(", ").join(sql.Placeholder() * len(columns)),
            updates=updates,
        )
        rows = [
            (datastream_id,)
            + tuple(getattr(result, column) for column in RESULT_COLUMNS)
            for result in results
        ]
        with self.connection.cursor() as cursor:
            cursor.executemany(query, rows)
        return len(rows)

    def delete_results(
        self, datastream_id: int, intervals=INTERVALS, start=None, end=None
    ) -> dict:
        """Delete result rows of a Datastream, optionally only buckets intersecting [start, end].

        Returns {interval: deleted rows}.
        """
        deleted = {}
        for interval in intervals:
            conditions = [sql.SQL("datastream_id = %s")]
            params = [datastream_id]
            if start is not None:
                conditions.append(sql.SQL("bucket_end >= %s"))
                params.append(start)
            if end is not None:
                conditions.append(sql.SQL("bucket_start <= %s"))
                params.append(end)
            query = sql.SQL("DELETE FROM {} WHERE {}").format(
                result_table(interval), sql.SQL(" AND ").join(conditions)
            )
            with self.connection.cursor() as cursor:
                cursor.execute(query, params)
                deleted[interval] = cursor.rowcount
        return deleted

    def delete_stale_results(
        self, datastream_id: int, interval: str, start, end, keep
    ) -> int:
        """Delete overlapping rows except the bucket starts recomputed in this transaction."""
        conditions = [
            sql.SQL("r.datastream_id = %s"),
            sql.SQL("r.bucket_start < %s"),
            sql.SQL(
                "NOT EXISTS (SELECT 1 FROM unnest(%s::timestamptz[]) AS kept(bucket_start) "
                "WHERE kept.bucket_start = r.bucket_start)"
            ),
        ]
        params = [datastream_id, end, list(keep)]
        if start is not None:
            conditions.append(sql.SQL("r.bucket_end > %s"))
            params.append(start)
        query = sql.SQL("DELETE FROM {} AS r WHERE {}").format(
            result_table(interval), sql.SQL(" AND ").join(conditions)
        )
        with self.connection.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.rowcount

    def delete_configuration(self, datastream_id: int) -> bool:
        """Delete the configuration of a Datastream; False if there was none."""
        rows = self.query_rows(
            "DELETE FROM aggregation.datastream_configuration WHERE datastream_id = %s RETURNING id",
            (datastream_id,),
        )
        return bool(rows)

    def set_initialized(self, datastream_id: int, initialized: bool) -> None:
        """Set the initialized flag of one Datastream."""
        with self.connection.cursor() as cursor:
            cursor.execute(
                "UPDATE aggregation.datastream_configuration SET initialized = %s WHERE datastream_id = %s",
                (initialized, datastream_id),
            )

    def mark_initialized(self, datastream_ids) -> None:
        """Set initialized = true for the given Datastreams."""
        ids = list(datastream_ids)
        if ids:
            with self.connection.cursor() as cursor:
                cursor.execute(
                    "UPDATE aggregation.datastream_configuration SET initialized = TRUE WHERE datastream_id = ANY(%s)",
                    (ids,),
                )

    def save_watermark(self, watermark: datetime | None) -> None:
        """Save the global watermark; None resets it."""
        with self.connection.cursor() as cursor:
            cursor.execute(
                "UPDATE aggregation.service_state SET watermark = %s",
                (watermark,),
            )

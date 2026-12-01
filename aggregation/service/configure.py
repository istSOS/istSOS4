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

"""Maintenance command line for the aggregation configurations.

Configurations are created with the API (POST /Aggregations). This command
does what the API does not: show the service state, delete a configuration
together with its results, reset a Datastream or the watermark.

    python -m service.configure list
    python -m service.configure remove --datastream-id 7 [--with-results]
    python -m service.configure reset --datastream-id 7 [--watermark]

Environment: AGGREGATION_DB_DSN, e.g.
    host=localhost port=45432 dbname=istsos user=postgres password=***
"""

import argparse
import sys
from dataclasses import asdict

import psycopg
from service import settings
from service.store import Store


def build_parser() -> argparse.ArgumentParser:
    """Command-line parser with the list, remove and reset commands."""
    parser = argparse.ArgumentParser(
        prog="python -m service.configure",
        description="Maintenance of the aggregation configurations (create them with the API).",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser(
        "list", help="show the configurations and their result rows"
    )

    remove = commands.add_parser("remove", help="delete a configuration")
    remove.add_argument("--datastream-id", type=int, required=True)
    remove.add_argument(
        "--with-results",
        action="store_true",
        help="also delete its result rows",
    )

    reset = commands.add_parser(
        "reset",
        help="delete the results of a Datastream and mark it not initialized",
    )
    reset.add_argument("--datastream-id", type=int, required=True)
    reset.add_argument(
        "--watermark",
        action="store_true",
        help="also reset the global watermark",
    )
    return parser


def print_configurations(store: Store) -> None:
    """Print the watermark, every configuration and its result rows."""
    watermark = store.watermark()
    print(f"watermark: {watermark.isoformat() if watermark else None}")
    configurations = store.all_configurations()
    if not configurations:
        print("no configurations")
        return
    for config in configurations:
        options = {
            key: value
            for key, value in asdict(config).items()
            if key not in ("id", "datastream_id") and value is not None
        }
        counts = store.result_counts(config.datastream_id)
        print(
            f"\ndatastream {config.datastream_id} (configuration {config.id})"
        )
        print(
            "  "
            + ", ".join(f"{key}={value}" for key, value in options.items())
        )
        print(
            "  result rows: "
            + ", ".join(
                f"{interval}={rows}" for interval, rows in counts.items()
            )
        )


def run(args: argparse.Namespace, store: Store) -> int:
    """Execute one command; return the exit code."""
    if args.command == "list":
        print_configurations(store)
        return 0
    if args.command == "remove":
        deleted = (
            store.delete_results(args.datastream_id)
            if args.with_results
            else {}
        )
        if not store.delete_configuration(args.datastream_id):
            store.rollback()
            print(
                f"no configuration for datastream {args.datastream_id}",
                file=sys.stderr,
            )
            return 1
        store.commit()
        print(f"configuration of datastream {args.datastream_id} deleted")
        if deleted:
            print(f"result rows deleted: {deleted}")
        return 0
    if args.command == "reset":
        deleted = store.delete_results(args.datastream_id)
        store.set_initialized(args.datastream_id, False)
        if args.watermark:
            store.save_watermark(None)
        store.commit()
        print(
            f"datastream {args.datastream_id}: result rows deleted {deleted}, initialized = false"
        )
        if args.watermark:
            print("global watermark reset")
        return 0
    raise AssertionError(args.command)


def main(argv=None) -> int:
    """Entry point: parse the arguments, connect, run the command."""
    args = build_parser().parse_args(argv)
    store = Store.connect(settings.database_dsn())
    try:
        return run(args, store)
    except psycopg.Error as error:
        store.rollback()
        message = error.diag.message_primary or str(error)
        print(f"database refused the change: {message}", file=sys.stderr)
        return 1
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())

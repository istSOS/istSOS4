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
together with its results, reset Datastreams or the watermark.

    python -m service.configure list
    python -m service.configure remove --datastream-id 7 [--with-results]
    python -m service.configure reset --datastream-id 7 12 [--watermark]
    python -m service.configure reset --datastreams Ta_CAR,WT_BOL_PTC

reset takes Datastream ids (--datastream-id), names (--datastreams, separated
by spaces or commas) or both. An ambiguous name must be selected by ID. If any
selector is invalid, the command makes no changes.

Environment: AGGREGATION_DB_DSN, e.g.
    host=localhost port=45432 dbname=istsos user=postgres password=***
"""

import argparse
import sys
from dataclasses import asdict

import psycopg
from service import settings
from service.store import Store


class SelectionError(Exception):
    """Datastreams that cannot be selected (unknown name or no configuration)."""


def add_selection_arguments(parser, with_all: bool = False) -> None:
    """--datastream-id and --datastreams (and --all) options of a command."""
    parser.add_argument(
        "--datastream-id",
        type=int,
        nargs="+",
        default=[],
        help="Datastream ids",
    )
    parser.add_argument(
        "--datastreams",
        nargs="+",
        default=[],
        help="Datastream names, separated by spaces or commas",
    )
    if with_all:
        parser.add_argument(
            "--all",
            action="store_true",
            help="every enabled configuration",
        )


def split_names(values) -> list[str]:
    """Names from values like 'Ta_CAR,RH_CAR' 'WT_BOL_PTC', without duplicates."""
    names = []
    for value in values:
        for name in value.split(","):
            name = name.strip()
            if name and name not in names:
                names.append(name)
    return names


def check_selection(parser, args) -> None:
    """At least one way of selecting Datastreams; --all alone."""
    chosen = bool(args.datastream_id or args.datastreams)
    if getattr(args, "all", False):
        if chosen:
            parser.error(
                "--all cannot be used with --datastream-id or --datastreams"
            )
        return
    if not chosen:
        parser.error("give --datastream-id or --datastreams")


def selected_datastreams(store: Store, args) -> tuple[list[int], list[str]]:
    """Datastream ids selected by the arguments, and the problems found.

    With --all: every enabled configuration. Otherwise the ids and the names
    given, in that order. Unknown or ambiguous names and Datastreams
    without a configuration are reported and left out.
    """
    if getattr(args, "all", False):
        return [
            config.datastream_id for config in store.enabled_configurations()
        ], []
    problems = []
    names = split_names(args.datastreams)
    matches = store.datastream_ids(names) if names else {}
    found = {}
    for name in names:
        matching_ids = matches.get(name, [])
        if not matching_ids:
            problems.append(f"{name}: Datastream not found")
        elif len(matching_ids) > 1:
            ids_text = ", ".join(map(str, matching_ids))
            problems.append(
                f"{name}: multiple Datastreams match (IDs: {ids_text}). "
                "Use --datastream-id"
            )
        else:
            found[name] = matching_ids[0]
    ids = list(dict.fromkeys([*args.datastream_id, *found.values()]))
    configured = {
        config.datastream_id for config in store.all_configurations()
    }
    labels = {datastream_id: name for name, datastream_id in found.items()}
    for datastream_id in ids:
        if datastream_id not in configured:
            label = labels.get(datastream_id, f"datastream {datastream_id}")
            problems.append(f"{label}: no configuration")
    return [
        datastream_id for datastream_id in ids if datastream_id in configured
    ], problems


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
        help="delete the results of Datastreams and mark them not initialized",
    )
    add_selection_arguments(reset)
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
        datastream_ids, problems = selected_datastreams(store, args)
        if problems:
            for problem in problems:
                print(problem, file=sys.stderr)
            print("nothing reset", file=sys.stderr)
            return 1
        for datastream_id in datastream_ids:
            deleted = store.delete_results(datastream_id)
            store.set_initialized(datastream_id, False)
            print(
                f"datastream {datastream_id}: result rows deleted {deleted}, initialized = false"
            )
        if args.watermark:
            store.save_watermark(None)
            print("global watermark reset")
        store.commit()
        return 0
    raise AssertionError(args.command)


def main(argv=None) -> int:
    """Entry point: parse the arguments, connect, run the command."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "reset":
        check_selection(parser, args)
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

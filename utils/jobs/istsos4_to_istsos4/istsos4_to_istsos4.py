"""Copy entities (default) or, with --observations, observations between two
istSOS4 SensorThings API instances."""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from typing import Any, Iterable, Iterator

import requests
from istsos4_client import (
    Client,
    Datastream,
    Entity,
    Network,
    Observation,
    TimeInterval,
)
from istsos4_client.client import MAX_ROWS_PER_BULK

HERE = Path(__file__).resolve().parent

logger = logging.getLogger(__name__)

SOURCE_EXPAND = "Thing($expand=Locations),Sensor,ObservedProperty"


def load_env(path: Path = HERE / ".env") -> None:
    """Load a small dotenv file without requiring python-dotenv."""
    if not path.is_file():
        return

    for line_number, raw_line in enumerate(
        path.read_text(encoding="utf-8").splitlines(), start=1
    ):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"Invalid .env entry on line {line_number}")
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def optional_env(name: str) -> str | None:
    """None (not "") when unset, so Client skips /Login on an open instance."""
    return os.getenv(name, "").strip() or None


def quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def has_login(url: str) -> bool:
    """/Login exists only with AUTHORIZATION=1. Probed with an empty POST: 422
    (missing credentials) when it exists, 404/405 when it does not. A GET is
    no use: with ANONYMOUS_VIEWER=1 it gets 404 even when /Login exists."""
    response = requests.post(f"{url.rstrip('/')}/Login", timeout=30)
    return response.status_code not in (404, 405)


def has_networks(client: Client) -> bool:
    """/Networks exists only with NETWORK=1. Asked with the client's login,
    because with authorization an anonymous request gets 401 either way."""
    try:
        next(client.iter_list(Network, top=1), None)
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            return False
        raise
    return True


def make_client(prefix: str) -> tuple[Client, bool]:
    """Client for ISTSOS4_<prefix>_* and whether that instance has Networks.
    Credentials are ignored when the instance has no authorization."""
    url = required_env(f"ISTSOS4_{prefix}_URL")
    user = optional_env(f"ISTSOS4_{prefix}_USER")
    if user and not has_login(url):
        logger.info("%s has no authorization: ignoring its credentials", url)
        user = None
    password = optional_env(f"ISTSOS4_{prefix}_PASSWORD") if user else None
    client = Client(url, user, password)
    return client, has_networks(client)


def network_filter(name: str, has_networks: bool, label: str) -> str:
    if name and not has_networks:
        logger.warning(
            "%s has no Networks: ignoring NETWORK_%s=%s", label, label, name
        )
        return ""
    return name


def list_datastreams(
    client: Client, network_name: str, expand: str | None = None
) -> list[Datastream]:
    return client.list(
        Datastream,
        filter=(
            f"Network/name eq {quote(network_name)}" if network_name else None
        ),
        orderby="name",
        expand=expand,
    )


def get_or_create(client: Client, entity: Entity, commit_message: str) -> int:
    """Reuse the target entity with the same name, else create it. Returns its id."""
    kind = type(entity).__name__
    found = next(
        client.iter_list(
            type(entity), filter=f"name eq {quote(entity.name)}", top=1
        ),
        None,
    )
    if found:
        logger.info("%s %s already exists", kind, entity.name)
        return found.iot_id
    client.post(
        entity, commit_message=f"{commit_message}, {kind} {entity.name}"
    )
    logger.info("%s %s created", kind, entity.name)
    return entity.iot_id


def copy_entities(
    target: Client,
    source_datastreams: dict[str, Datastream],
    datastream_mapping: dict[str, str],
    network_to: str,
    target_networks: bool,
    commit_message: str,
) -> None:
    """Recreate each source Datastream, with its Thing, Locations, Sensor,
    ObservedProperty and Network, in the target. Entities are matched by name.
    """
    ids: dict[tuple[str, str], int] = {}

    def target_id(entity: Entity, **update: Any) -> int:
        key = (type(entity).__name__, entity.name)
        if key not in ids:
            ids[key] = get_or_create(
                target,
                entity.model_copy(update={"iot_id": None, **update}),
                commit_message,
            )
        return ids[key]

    for name, source_datastream in source_datastreams.items():
        thing = source_datastream.thing
        if not target_networks:
            network = None
        elif network_to:
            network = Network(name=network_to)
        elif source_datastream.network:
            network = source_datastream.network
        else:
            raise ValueError(
                f"Datastream {name} has no Network in the source, but the "
                "target requires one: set NETWORK_TO"
            )
        network_id = target_id(network) if network else None
        target_name = datastream_mapping[name]
        datastream = source_datastream.model_copy(
            update={
                "iot_id": None,
                "name": target_name,
                "thing": target_id(
                    thing,
                    locations=[
                        target_id(location)
                        for location in thing.locations or []
                    ],
                ),
                "sensor": target_id(source_datastream.sensor),
                "observed_property": target_id(
                    source_datastream.observed_property
                ),
                "network": network_id,
            }
        )
        get_or_create(target, datastream, commit_message)


def parse_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


def parse_names(name: str) -> list[str]:
    return [
        value.strip()
        for value in os.getenv(name, "").split(",")
        if value.strip()
    ]


def datastream_name_mapping() -> dict[str, str]:
    source_names = parse_names("DATASTREAMS_FROM")
    target_names = parse_names("DATASTREAMS_TO")
    if not target_names:
        return {name: name for name in source_names}
    if len(source_names) != len(target_names):
        raise ValueError(
            "DATASTREAMS_FROM and DATASTREAMS_TO must contain the same "
            "number of names"
        )
    if len(source_names) != len(set(source_names)):
        raise ValueError("DATASTREAMS_FROM contains duplicate names")
    return dict(zip(source_names, target_names))


def parse_optional_timestamp(name: str) -> datetime | None:
    value = os.getenv(name, "").strip()
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"{name} must be an ISO 8601 timestamp: {value}"
        ) from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{name} must include a timezone: {value}")
    return parsed.astimezone(timezone.utc)


def is_nodata(
    result: Any, nodata_value: float, tolerance: float = 1e-9
) -> bool:
    """True if a result equals the no-data sentinel (numeric, tolerant compare)."""
    if result is None:
        return False
    try:
        number = float(result)
    except (TypeError, ValueError):
        return False
    return abs(number - nodata_value) <= tolerance


def chunked(
    iterable: Iterable[Observation], size: int
) -> Iterator[list[Observation]]:
    """Yield successive lists of at most `size` items from a stream."""
    iterator = iter(iterable)
    while True:
        chunk = list(islice(iterator, size))
        if not chunk:
            return
        yield chunk


def index_datastreams(
    datastreams: list[Datastream], label: str
) -> dict[str, Datastream]:
    indexed: dict[str, Datastream] = {}
    for datastream in datastreams:
        name = datastream.name
        if not name:
            raise ValueError(f"A {label} datastream has no name")
        if name in indexed:
            raise ValueError(f"Duplicate {label} datastream name: {name}")
        indexed[name] = datastream
    return indexed


def observation_filter(
    datastream_id: int, start: str | None, end: str | None
) -> str:
    parts = [f"Datastream/@iot.id eq {datastream_id}"]
    if start:
        parts.append(f"phenomenonTime ge {start}")
    if end:
        parts.append(f"phenomenonTime le {end}")
    return " and ".join(parts)


def copy_datastream_observations(
    source: Client,
    target: Client,
    source_datastream: Datastream,
    target_datastream: Datastream,
    start: str | None,
    end: str | None,
    import_nodata: bool,
    nodata_value: float | None,
    chunk_size: int,
    page_size: int,
    commit_message: str,
) -> tuple[int, int, int]:
    copied = 0
    skipped_existing = 0
    skipped_nodata = 0
    target_id = target_datastream.iot_id
    observations = source.iter_list(
        Observation,
        filter=observation_filter(source_datastream.iot_id, start, end),
        orderby="phenomenonTime",
        top=page_size,
    )
    # Process one insert's worth of observations at a time. For each block we run
    # a single anti-duplicate query over the block's day span, then send what is
    # missing as one bulk request.
    for block in chunked(observations, chunk_size):
        days = [phenomenon_time_day(observation) for observation in block]
        block_start, _ = utc_day_interval(min(days))
        _, block_end = utc_day_interval(max(days))
        existing_times = {
            phenomenon_time_key(existing)
            for existing in target.iter_list(
                Observation,
                filter=observation_filter(target_id, block_start, block_end),
                select="phenomenonTime",
                top=page_size,
            )
        }
        pending = [
            observation
            for observation in block
            if phenomenon_time_key(observation) not in existing_times
        ]
        skipped_existing += len(block) - len(pending)

        if not import_nodata and nodata_value is not None:
            to_send = [
                observation
                for observation in pending
                if not is_nodata(observation.result, nodata_value)
            ]
            skipped_nodata += len(pending) - len(to_send)
        else:
            to_send = pending

        if to_send:
            target.bulk_observations(
                [
                    Observation(
                        datastream=target_id,
                        phenomenon_time=observation.phenomenon_time,
                        result=observation.result,
                        result_time=observation.result_time,
                        result_quality=observation.result_quality,
                    )
                    for observation in to_send
                ],
                commit_message=(
                    f"{commit_message}, datastream {target_datastream.name} "
                    f"from {utc_iso(phenomenon_time_start(to_send[0]))} "
                    f"to {utc_iso(phenomenon_time_start(to_send[-1]))}"
                ),
            )
            copied += len(to_send)
    return copied, skipped_existing, skipped_nodata


def phenomenon_time_start(observation: Observation) -> datetime:
    time = observation.phenomenon_time
    start = time.start if isinstance(time, TimeInterval) else time
    return start.astimezone(timezone.utc)


def phenomenon_time_key(observation: Observation) -> str:
    """Canonical form of an instant or interval, for cross-server comparison.

    Two istSOS4 versions spell the same instant differently
    ("2025-02-05T11:00:00+00:00" vs "2025-02-05T11:00:00Z"), so comparing the
    raw strings never matches: every already-imported observation looks new and
    gets resent, which the target rejects with a 409. Normalising to UTC makes
    both spellings land on the same key.
    """
    time = observation.phenomenon_time
    key = phenomenon_time_start(observation).isoformat()
    if isinstance(time, TimeInterval):
        key += f"/{time.end.astimezone(timezone.utc).isoformat()}"
    return key


def utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def phenomenon_time_day(observation: Observation) -> date:
    """Return the UTC day containing a phenomenon time or interval start."""
    return phenomenon_time_start(observation).date()


def utc_day_interval(day: date) -> tuple[str, str]:
    start = datetime.combine(day, datetime.min.time(), timezone.utc)
    end = start + timedelta(days=1) - timedelta(microseconds=1)
    return (
        start.isoformat().replace("+00:00", "Z"),
        end.isoformat().replace("+00:00", "Z"),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Copy Datastreams with their Things, Locations, Sensors, "
        "ObservedProperties and Networks between two istSOS4 instances, or "
        "with --observations their observations."
    )
    parser.add_argument(
        "--observations",
        action="store_true",
        help="Copy observations into Datastreams that already exist in the target.",
    )
    parser.add_argument(
        "--commit-message",
        default="Copy from istSOS4",
        help="Commit message of the created entities (default mode).",
    )
    return parser.parse_args()


def run() -> None:
    args = parse_args()
    load_env()
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    start_dt = parse_optional_timestamp("TIMESTAMP_START_FROM")
    end_dt = parse_optional_timestamp("TIMESTAMP_END_FROM")
    if start_dt and end_dt and start_dt > end_dt:
        raise ValueError(
            "TIMESTAMP_START_FROM must not be after TIMESTAMP_END_FROM"
        )

    import_nodata = parse_bool(os.getenv("IMPORT_NODATA", "true"))
    nodata_value: float | None = None
    if not import_nodata:
        raw_nodata = os.getenv("NODATA_VALUE", "-999.9").strip()
        try:
            nodata_value = float(raw_nodata)
        except ValueError as exc:
            raise ValueError(
                f"NODATA_VALUE must be a number: {raw_nodata}"
            ) from exc

    raw_page_size = os.getenv("PAGE_SIZE", "10000").strip()
    if not raw_page_size.isdigit() or int(raw_page_size) < 1:
        raise ValueError(
            f"PAGE_SIZE must be a positive integer: {raw_page_size}"
        )
    page_size = int(raw_page_size)

    # Empty user/password means the instance needs no login.
    source, source_networks = make_client("FROM")
    target, target_networks = make_client("TO")
    network_from = network_filter(
        os.getenv("NETWORK_FROM", "").strip(), source_networks, "FROM"
    )
    network_to = network_filter(
        os.getenv("NETWORK_TO", "").strip(), target_networks, "TO"
    )
    expand = None
    if not args.observations:
        expand = SOURCE_EXPAND + (",Network" if source_networks else "")
    datastream_mapping = datastream_name_mapping()
    datastreams_from = set(datastream_mapping)

    source_datastreams = index_datastreams(
        list_datastreams(source, network_from, expand),
        "source",
    )
    if datastreams_from:
        missing_datastreams = sorted(
            datastreams_from - set(source_datastreams)
        )
        if missing_datastreams:
            raise ValueError(
                "Source datastreams not found: "
                + ", ".join(missing_datastreams)
            )
        source_datastreams = {
            name: datastream
            for name, datastream in source_datastreams.items()
            if name in datastreams_from
        }
    if not datastream_mapping:
        datastream_mapping = {name: name for name in source_datastreams}
    commit_message = (
        f"execution time "
        f"{datetime.now().astimezone().isoformat(timespec='seconds')}, "
        f"{args.commit_message}, "
        f"source {source.base_url}"
    )
    if not args.observations:
        logger.info("Copying %d datastreams", len(source_datastreams))
        copy_entities(
            target,
            source_datastreams,
            datastream_mapping,
            network_to,
            target_networks,
            commit_message,
        )
        logger.info("Completed")
        return

    target_datastreams = index_datastreams(
        list_datastreams(target, network_to), "target"
    )
    missing = sorted(
        (source_name, target_name)
        for source_name, target_name in datastream_mapping.items()
        if target_name not in target_datastreams
    )
    if missing:
        logger.warning(
            "Skipping datastreams not found in target: %s",
            ", ".join(
                f"{source_name} -> {target_name}"
                for source_name, target_name in missing
            ),
        )
        source_datastreams = {
            name: datastream
            for name, datastream in source_datastreams.items()
            if datastream_mapping[name] in target_datastreams
        }

    start = start_dt.isoformat().replace("+00:00", "Z") if start_dt else None
    end = end_dt.isoformat().replace("+00:00", "Z") if end_dt else None
    chunk_size = MAX_ROWS_PER_BULK
    total = 0
    total_skipped_existing = 0
    total_skipped_nodata = 0
    interval = f"from {start or 'the beginning'} to {end or 'the end'}"
    logger.info(
        "Copying observations of %d existing datastreams %s, in blocks of up to %d",
        len(source_datastreams),
        interval,
        chunk_size,
    )
    if not import_nodata:
        logger.info(
            "Discarding no-data observations equal to %s", nodata_value
        )
    for name, source_datastream in source_datastreams.items():
        target_name = datastream_mapping[name]
        count, skipped_existing, skipped_nodata = copy_datastream_observations(
            source,
            target,
            source_datastream,
            target_datastreams[target_name],
            start,
            end,
            import_nodata,
            nodata_value,
            chunk_size,
            page_size,
            commit_message,
        )
        total += count
        total_skipped_existing += skipped_existing
        total_skipped_nodata += skipped_nodata
        label = name if name == target_name else f"{name} -> {target_name}"
        message = f"{label}: {count} observations copied, {skipped_existing} already in target"
        if skipped_nodata:
            message += f", {skipped_nodata} no-data skipped"
        logger.info(message)
    summary = f"Completed: {total} observations copied, {total_skipped_existing} already in target"
    if total_skipped_nodata:
        summary += f", {total_skipped_nodata} no-data skipped"
    logger.info(summary)


if __name__ == "__main__":
    run()

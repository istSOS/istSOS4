"""Validation and caller-visible lookup of the JSONB virtual definition."""

import ast
import json
import keyword
import math
import re
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime
from itertools import pairwise

from app.v1.endpoints.exceptions import BadRequest, NotFound

from .expression import RESERVED, parse_expression

MAX_SOURCES = 8
MAX_EXPRESSIONS = 8
MAX_ID = 2**63 - 1
DATASTREAMS = 'sensorthings."Datastream"'


@dataclass(frozen=True)
class Source:
    alias: str
    id: int


@dataclass(frozen=True)
class Formula:
    start: datetime | None
    end: datetime | None
    text: str
    tree: object


@dataclass(frozen=True)
class VariableRow:
    start: datetime | None
    end: datetime | None
    lower: float | None
    upper: float | None
    values: dict[str, float]


@dataclass(frozen=True)
class VariableTable:
    selector: str | None
    rows: tuple[VariableRow, ...]


@dataclass(frozen=True)
class Definition:
    sources: tuple[Source, ...]
    formulas: tuple[Formula, ...]
    variables: VariableTable | None = None
    result_precision: int | None = None


def virtual(properties):
    return isinstance(properties, dict) and "virtual" in properties


def bound(value):
    if value is None:
        return None
    try:
        instant = datetime.fromisoformat(value)
        if instant.utcoffset() is not None:
            return instant
    except (TypeError, ValueError):
        pass
    raise ValueError(
        "Virtual validity bounds must be offset-aware ISO 8601 timestamps or null."
    )


def identifier(name):
    return (
        isinstance(name, str)
        and re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,31}", name)
        and not keyword.iskeyword(name)
        and name not in RESERVED
    )


def finite_number(value):
    if type(value) in (int, float):
        try:
            value = float(value)
            if math.isfinite(value):
                return value
        except OverflowError:
            pass
    raise ValueError(
        "Virtual variable values and numerical bounds must be finite numbers."
    )


def validate_variable_overlaps(rows):
    # Sweep time boundaries. Active numerical intervals must be disjoint, so
    # an entering interval only needs to check its two neighbors.
    events = []
    for index, row in enumerate(rows):
        interval = (
            -math.inf if row.lower is None else row.lower,
            index,
            math.inf if row.upper is None else row.upper,
        )
        events.append(((row.start is not None, row.start), True, interval))
        if row.end is not None:
            events.append(((True, row.end), False, interval))
    active = []
    for _, entering, interval in sorted(events):
        position = bisect_left(active, interval)
        if not entering:
            active.pop(position)
            continue
        low, _, high = interval
        if (position and active[position - 1][2] > low) or (
            position < len(active) and active[position][0] < high
        ):
            raise ValueError("Virtual variable rows overlap.")
        active.insert(position, interval)


def parse_variables(config, aliases):
    if not isinstance(config, dict) or set(config) - {"selector", "rows"}:
        raise ValueError("Virtual variables require rows and allow one selector.")
    selector = config.get("selector")
    if "selector" in config and (
        not isinstance(selector, str) or selector not in aliases
    ):
        raise ValueError("The virtual variable selector must name a source alias.")
    entries = config.get("rows")
    if not isinstance(entries, list) or not entries:
        raise ValueError("Virtual variables require a nonempty rows array.")
    rows = []
    names = None
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) - {
            "validFrom",
            "validTo",
            "lower",
            "upper",
            "values",
        }:
            raise ValueError("Invalid virtual variable row.")
        start, end = bound(entry.get("validFrom")), bound(entry.get("validTo"))
        low, high = entry.get("lower"), entry.get("upper")
        if selector is None and (low is not None or high is not None):
            raise ValueError("Numerical variable bounds require a selector.")
        low = None if low is None else finite_number(low)
        high = None if high is None else finite_number(high)
        if (start is not None and end is not None and start >= end) or (
            low is not None and high is not None and low >= high
        ):
            raise ValueError("Virtual variable row bounds must be increasing.")
        values = entry.get("values")
        if not isinstance(values, dict) or not values:
            raise ValueError("Each virtual variable row needs a nonempty values object.")
        if names is None:
            names = values.keys()
            if any(not identifier(name) or name in aliases for name in names):
                raise ValueError(
                    "Virtual variable names must be valid non-reserved identifiers distinct from source aliases."
                )
        elif values.keys() != names:
            raise ValueError("Virtual variable rows must define the same names.")
        rows.append(
            VariableRow(
                start, end, low, high,
                {name: finite_number(value) for name, value in values.items()},
            )
        )
    validate_variable_overlaps(rows)
    return VariableTable(selector, tuple(rows))


def parse_definition(config):
    if (
        not isinstance(config, dict)
        or not {"sources", "expressions"} <= config.keys()
        or config.keys() - {"sources", "expressions", "variables", "resultPrecision"}
    ):
        raise ValueError("A virtual definition requires sources and expressions.")
    sources = config["sources"]
    expressions = config["expressions"]
    if not isinstance(sources, list) or not 1 <= len(sources) <= MAX_SOURCES:
        raise ValueError(f"Configure between 1 and {MAX_SOURCES} virtual sources.")
    if (
        not isinstance(expressions, list)
        or not 1 <= len(expressions) <= MAX_EXPRESSIONS
    ):
        raise ValueError(
            f"Configure between 1 and {MAX_EXPRESSIONS} virtual expressions."
        )

    aliases = set()
    parsed_sources = []
    for source in sources:
        if not isinstance(source, dict) or set(source) != {"alias", "datastreamId"}:
            raise ValueError("Each virtual source requires alias and datastreamId.")
        alias, stream_id = source["alias"], source["datastreamId"]
        if not identifier(alias) or alias in aliases:
            raise ValueError(
                "Virtual source aliases must be unique, valid, non-reserved identifiers."
            )
        if type(stream_id) is not int or not 1 <= stream_id <= MAX_ID:
            raise ValueError("Invalid virtual source Datastream ID.")
        aliases.add(alias)
        parsed_sources.append(Source(alias, stream_id))

    variables = (
        parse_variables(config["variables"], aliases) if "variables" in config else None
    )
    value_names = aliases | variables.rows[0].values.keys() if variables else aliases
    precision = config.get("resultPrecision")
    if "resultPrecision" in config and (type(precision) is not int or precision < 0):
        raise ValueError("Virtual resultPrecision must be a non-negative integer.")

    formulas = []
    nodes = 0
    for entry in expressions:
        if (
            not isinstance(entry, dict)
            or "expression" not in entry
            or set(entry) - {"expression", "validFrom", "validTo"}
        ):
            raise ValueError(
                "Each virtual expression requires expression and optional validity bounds."
            )
        start, end = bound(entry.get("validFrom")), bound(entry.get("validTo"))
        if start is not None and end is not None and start >= end:
            raise ValueError("validFrom must precede validTo.")
        text = entry["expression"]
        tree = parse_expression(text, value_names)
        nodes += sum(1 for _ in ast.walk(tree))
        if nodes > 128:
            raise ValueError(
                "Virtual expressions exceed the combined complexity limit."
            )
        formulas.append(Formula(start, end, text, tree))
    formulas.sort(key=lambda formula: (formula.start is not None, formula.start))
    for before, after in pairwise(formulas):
        if before.end is None or after.start is None or before.end > after.start:
            raise ValueError("Virtual expression validity intervals overlap.")
    return Definition(tuple(parsed_sources), tuple(formulas), variables, precision)


async def source_rows(connection, sources):
    return {
        row["id"]: row["virtual"]
        for row in await connection.fetch(
            f"""SELECT id, coalesce(jsonb_typeof(properties) = 'object'
                                    AND properties ? 'virtual', false) AS virtual
                FROM {DATASTREAMS} WHERE id = ANY($1::bigint[])""",
            list({source.id for source in sources}),
        )
    }


async def datastream_properties(connection, stream_id):
    row = await connection.fetchrow(
        f"SELECT properties FROM {DATASTREAMS} WHERE id = $1", stream_id
    )
    if row is None:
        raise NotFound("Datastream not found.")
    value = row["properties"]
    return json.loads(value) if isinstance(value, str) else value


async def validate_write(connection, payload, *, stream_id=None):
    properties = payload.get("properties")
    if isinstance(properties, str):
        try:
            properties = json.loads(properties)
        except ValueError:
            # The generic Datastream write owns errors for unparseable physical JSON.
            properties = None
    if stream_id is not None:
        old = await datastream_properties(connection, stream_id)
        if "properties" not in payload:
            properties = old
        elif virtual(old) != virtual(properties):
            raise BadRequest(
                "A Datastream's physical or virtual classification is immutable."
            )
    if not virtual(properties):
        return
    if payload.get("Observations"):
        raise BadRequest("Virtual observations are read-only.")
    if any(
        payload.get(key) is not None
        for key in ("phenomenonTime", "resultTime", "observedArea")
    ):
        raise BadRequest("Virtual Datastream metadata is derived from its sources.")
    if "properties" not in payload:
        return
    try:
        definition = parse_definition(properties["virtual"])
    except ValueError as exc:
        raise BadRequest(str(exc)) from exc
    found = await source_rows(connection, definition.sources)
    if any(found.get(source.id) is not False for source in definition.sources):
        raise BadRequest(
            "Each virtual source must be an accessible physical Datastream."
        )


async def require_physical(connection, stream_id):
    properties = await datastream_properties(connection, stream_id)
    if virtual(properties):
        raise BadRequest("Virtual observations are read-only.")

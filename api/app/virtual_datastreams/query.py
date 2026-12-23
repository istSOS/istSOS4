"""Caller-scoped virtual observations and their OData relation."""

import ast
import json

from app import HOSTNAME, SUBPATH, TOP_VALUE, VERSION
from app.sta2rest.filter_visitor import FilterVisitor
from app.sta2rest.odata_query import ast as odata
from app.sta2rest.odata_query.exceptions import ODataException
from app.sta2rest.odata_query.grammar import ODataLexer, ODataParser
from app.sta2rest.sta2rest import STA2REST
from app.sta2rest.visitors import get_orderby_attr
from app.utils.utils import build_nextLink
from app.v1.endpoints.exceptions import BadRequest, Conflict
from sqlalchemy import (
    BigInteger,
    DateTime,
    Double,
    Integer,
    Numeric,
    Text,
    and_,
    case,
    cast,
    column,
    func,
    literal,
    or_,
    select,
    table,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

from .configuration import parse_definition, source_rows
from .expression import NO_DATA_VALUE, NO_ERROR, ZERO, Compiler, decimal
from .variables import lookup

TIME = DateTime(timezone=True)
NO_DATA_QUALITY = 0  # Packed data state 00, with no checks or human review.
OBSERVATION = table(
    "Observation",
    column("id", BigInteger),
    column("datastream_id", BigInteger),
    column("phenomenonTimeStart", TIME),
    column("phenomenonTimeEnd", TIME),
    column("resultTime", TIME),
    column("resultNumber", Double),
    column("resultType", Integer),
    column("resultQuality", JSONB),
    column("featuresofinterest_id", BigInteger),
    schema="sensorthings",
)
FOI = table("FeaturesOfInterest", column("id", BigInteger), schema="sensorthings")
DIALECT = PGDialect_asyncpg(paramstyle="numeric_dollar")
BASE_URL = f"{HOSTNAME}{SUBPATH}{VERSION}"
OPTIONS = {"$filter", "$orderby", "$top", "$skip", "$count", "$select"}
FIELDS = {
    "@iot.id": "id",
    "id": "id",
    "phenomenonTime": "lo",
    "result": "result",
    "resultTime": "result_time",
    "resultQuality": "quality",
    "validTime": "valid_time",
}


class VirtualFilter(FilterVisitor):
    """Keep the same OData comparison and datetime rules on a typed relation."""

    def __init__(self, relation):
        super().__init__("Observation")
        self.columns = relation.c

    def visit(self, node):
        if not isinstance(
            node,
            (
                odata.Identifier,
                odata.Compare,
                odata.BoolOp,
                odata.UnaryOp,
                odata.Call,
                odata.Null,
                odata.DateTime,
                odata.Integer,
                odata.Float,
                odata.Boolean,
                odata._Comparator,
                odata._BoolOpToken,
                odata.Not,
                odata.USub,
                odata.List,
            ),
        ):
            raise BadRequest("Unsupported virtual Observation filter.")
        if isinstance(node, odata.Call) and not (
            node.func.name in {"lower", "upper"} and len(node.args) == 1
        ):
            raise BadRequest("Unsupported virtual Observation filter function.")
        return super().visit(node)

    def visit_Identifier(self, node):
        field = FIELDS.get(node.name)
        if field is None or field not in self.columns:
            raise BadRequest(
                f"Unsupported virtual Observation filter field: {node.name}."
            )
        return self.columns[field]

    def temporal_bound(self, attr, bound):
        if attr is self.columns.lo:
            # Keep scalar bounds distinct from the bare interval column.
            column = self.columns.lo if bound == "lower" else self.columns.hi
            return column.label(None)
        if attr is self.columns.get("result_time"):
            return attr
        return super().temporal_bound(attr, bound)

    def phenomenon_time_bounds(self, attr):
        return (self.columns.lo, self.columns.hi) if attr is self.columns.lo else None

    def visit_Compare(self, node):
        # A typed result does not need the physical visitor's result-type dispatch.
        if any(
            isinstance(value, odata.Identifier) and value.name == "result"
            for value in (node.left, node.right)
        ):
            return self.visit(node.comparator)(
                self.visit(node.left), self.visit(node.right)
            )
        return super().visit_Compare(node)


def time_field(node):
    if isinstance(node, odata.Identifier):
        return node.name == "phenomenonTime"
    return (
        isinstance(node, odata.Call)
        and node.func.name in {"lower", "upper"}
        and len(node.args) == 1
        and isinstance(node.args[0], odata.Identifier)
        and node.args[0].name == "phenomenonTime"
    )


def time_only(node):
    if isinstance(node, odata.BoolOp):
        return time_only(node.left) and time_only(node.right)
    return isinstance(node, odata.Compare) and (
        (time_field(node.left) and isinstance(node.right, odata.DateTime))
        or (time_field(node.right) and isinstance(node.left, odata.DateTime))
    )


def time_factors(node):
    if isinstance(node, odata.BoolOp) and isinstance(node.op, odata.And):
        yield from time_factors(node.left)
        yield from time_factors(node.right)
    elif time_only(node):
        yield node


def time_comparison(node):
    field, date, op = node.left, node.right, type(node.comparator)
    if isinstance(field, odata.DateTime):
        field, date = date, field
        op = {
            odata.Gt: odata.Lt,
            odata.GtE: odata.LtE,
            odata.Lt: odata.Gt,
            odata.LtE: odata.GtE,
        }.get(op, op)
    return field, date.py_val, op


def source_time_condition(node, visitor):
    if isinstance(node, odata.BoolOp):
        return visitor.visit(node.op)(
            source_time_condition(node.left, visitor),
            source_time_condition(node.right, visitor),
        )
    condition = visitor.visit(node)
    field, instant, op = time_comparison(node)
    if isinstance(field, odata.Identifier) or field.func.name == "upper":
        # The index leads with the start bound. Every valid interval has start <= end.
        if op is odata.Lt:
            return condition & (visitor.columns.lo < instant)
        if op is odata.LtE or (op is odata.Eq and isinstance(field, odata.Call)):
            return condition & (visitor.columns.lo <= instant)
    return condition


def variable_candidates(rows, predicate):
    start, stop = None, None
    for factor in time_factors(predicate):
        if not isinstance(factor, odata.Compare):
            continue
        field, instant, op = time_comparison(factor)
        if instant.utcoffset() is None:
            continue
        is_lower = isinstance(field, odata.Call) and field.func.name == "lower"
        is_upper = isinstance(field, odata.Call) and field.func.name == "upper"
        # A lower bound on the end says nothing about the start. Any upper
        # bound on the end also bounds the start of a valid interval.
        if not is_upper and (op in (odata.Gt, odata.GtE) or op is odata.Eq and is_lower):
            start = instant if start is None else max(start, instant)
        if op in (odata.Lt, odata.LtE, odata.Eq):
            upper = (instant, op is not odata.Lt)
            stop = upper if stop is None else min(stop, upper)
    return [
        row
        for row in rows
        if (start is None or row.end is None or row.end > start)
        and (stop is None or row.start is None or (row.start, False) < stop)
    ]


def referenced_variables(definition):
    if definition.variables is None:
        return ()
    declared = definition.variables.rows[0].values
    # Only AST names need bindings or contributor bits. Even across all
    # formulas the existing node budget (including loads and operators) fits
    # these names and the source aliases in one bigint.
    return tuple(sorted({
        node.id
        for formula in definition.formulas
        for node in ast.walk(formula.tree)
        if isinstance(node, ast.Name) and node.id in declared
    }))


async def execute(connection, statement, *, scalar=False):
    compiled = statement.compile(dialect=DIALECT)
    args = [compiled.params[name] for name in compiled.positiontup]
    method = connection.fetchval if scalar else connection.fetch
    return await method(str(compiled), *args)


def source_scans(definition, available, predicate):
    table_ = OBSERVATION.c
    observation = (
        select(
            table_.id,
            table_.phenomenonTimeStart.label("lo"),
            table_.phenomenonTimeEnd.label("hi"),
            case((table_.resultType == 0, table_.resultNumber)).label("value"),
            table_.resultTime.label("result_time"),
            table_.featuresofinterest_id.label("foi"),
            table_.resultQuality.label("raw_quality"),
        )
        .where(
            table_.phenomenonTimeStart.is_not(None),
            table_.phenomenonTimeEnd >= table_.phenomenonTimeStart,
        )
        .add_columns(table_.datastream_id)
        .subquery()
    )
    visitor = VirtualFilter(observation)
    filters = [
        source_time_condition(factor, visitor) for factor in time_factors(predicate)
    ]
    return [
        select(observation)
        .where(
            observation.c.datastream_id == source.id
            if available.get(source.id) is False
            else literal(False),
            *filters,
        )
        .subquery()
        for source in definition.sources
    ]


def align(scans):
    joined = scans[0]
    lows, highs, columns = [], [], []
    for index, scan in enumerate(scans):
        s = scan.c
        if index:
            joined = joined.join(
                scan,
                and_(func.coalesce(*lows) == s.lo, func.coalesce(*highs) == s.hi),
                full=True,
            )
        lows.append(s.lo)
        highs.append(s.hi)
        columns.extend(
            s[field].label(f"{field}{index}")
            for field in ("id", "value", "result_time", "foi", "raw_quality")
        )
    return (
        select(
            func.coalesce(*lows).label("lo"),
            func.coalesce(*highs).label("hi"),
            *columns,
        )
        .select_from(joined)
        .subquery()
    )


def projection(definition, aligned, names=(), predicate=None, include_provenance=False):
    aliases = [source.alias for source in definition.sources]
    selector = None
    if names:
        variables = definition.variables
        if variables.selector is not None:
            selector = aliases.index(variables.selector)
        rows = variable_candidates(variables.rows, predicate)
        aligned = lookup(aligned, rows, names, selector, include_provenance)
    compiler = Compiler(aligned, aliases, names, selector)
    evaluated = []
    for formula in definition.formulas:
        validity = aligned.c.lo.is_not(None)
        if formula.start is not None:
            validity = validity & (aligned.c.lo >= formula.start)
        if formula.end is not None:
            validity = validity & (aligned.c.lo < formula.end)
        evaluated.append((validity, formula, compiler.visit(formula.tree, validity)))
    used = case(*[(active, expr.used) for active, _, expr in evaluated], else_=ZERO)
    value = case(*[(active, expr.value) for active, _, expr in evaluated])
    # The shortest round-trip decimal for a float has at most 324 fractional
    # digits, including subnormals. Higher precisions leave it unchanged.
    if definition.result_precision is not None and definition.result_precision < 324:
        value = case(
            (value == NO_DATA_VALUE, value),
            else_=cast(func.round(decimal(value), definition.result_precision), Double),
        )
    source_used = (
        used.bitwise_and(literal((1 << len(aliases)) - 1, BigInteger)) if names else used
    )
    error = case(
        *[(active, expr.error) for active, _, expr in evaluated],
        else_=literal("no_valid_expression"),
    )
    text = case(*[(active, literal(formula.text)) for active, formula, _ in evaluated])

    ids, fois, qualities, result_times, missing, unknown_quality = (
        [],
        [],
        [],
        [],
        [],
        [],
    )
    for index, _ in enumerate(definition.sources):
        contributes = used.bitwise_and(literal(1 << index, BigInteger)) != 0
        ident, foi, quality, time = (
            aligned.c[f"{field}{index}"]
            for field in ("id", "foi", "raw_quality", "result_time")
        )
        # All source type alternatives and casts remain inside a guarded CASE.
        quality_text = func.btrim(quality.op("#>>")(cast(literal("{}"), ARRAY(Text))))
        normalized = case(
            (func.jsonb_typeof(quality) == "number", cast(quality, Numeric)),
            (
                (func.jsonb_typeof(quality) == "string")
                & (func.length(quality_text) <= 32)
                & quality_text.op("~")(literal(r"^-?[0-9]+$")),
                cast(quality_text, Numeric),
            ),
        )
        ids.append(ident)
        fois.append((ident.is_not(None), foi))
        qualities.append(case((contributes, normalized)))
        result_times.append(case((contributes, time)))
        missing.append(contributes & ident.is_(None))
        unknown_quality.append(contributes & normalized.is_(None))

    diagnostic = func.coalesce(
        error,
        case(
            (or_(*missing), literal("missing_source_observation")),
            (value.is_(None), literal("null_result")),
            (value == NO_DATA_VALUE, literal("no_data_result")),
        ),
        NO_ERROR,
    )
    return (
        select(
            aligned.c.lo,
            aligned.c.hi,
            func.coalesce(*ids).label("id"),
            case(*fois).label("foi"),
            case((diagnostic.is_(None), value), else_=NO_DATA_VALUE).label("result"),
            case(
                (diagnostic.is_not(None), literal(NO_DATA_QUALITY, Numeric)),
                (
                    (source_used != 0) & ~or_(*unknown_quality),
                    func.least(*qualities),
                )
            ).label("quality"),
            func.greatest(*result_times).label("result_time"),
            cast(None, Text).label("valid_time"),
            used.label("used"),
            text.label("expression"),
            diagnostic.label("diagnostic"),
            *[
                aligned.c[f"{field}{index}"]
                for index in range(len(ids))
                for field in ("id", "raw_quality")
            ],
            *(
                [aligned.c.coefficients, aligned.c.boundaries]
                if names and include_provenance
                else []
            ),
        )
        .select_from(compiler.relation)
        .subquery()
    )


def time_json(value):
    return func.to_char(func.timezone("UTC", value), 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')


def provenance(row, stream_id, definition, available, unrestricted, names=()):
    sources = []
    for index, source in enumerate(definition.sources):
        exists = available.get(source.id) is False
        observation = row[f"id{index}"]
        contributor = row.used.bitwise_and(literal(1 << index, BigInteger)) != 0
        source_data = ["alias", source.alias, "used", contributor]
        if exists or unrestricted:
            source_data.extend(["datastreamId", source.id])
        state = case(
            (observation.is_(None), literal("missing_observation")),
            else_=literal("available"),
        )
        if not exists:
            state = literal(
                "deleted_source"
                if unrestricted and source.id not in available
                else "unavailable"
            )
        source_data.extend(
            [
                "status",
                state,
                "observationId",
                observation,
                "resultQuality",
                row[f"raw_quality{index}"],
            ]
        )
        sources.append(func.jsonb_build_object(*source_data))
    details = func.jsonb_build_object(
        "datastreamId",
        stream_id,
        "expression",
        row.expression,
        "sources",
        func.jsonb_build_array(*sources),
        "diagnostic",
        row.diagnostic,
    )
    if names:
        shift = len(definition.sources)
        values = (
            func.unnest(literal(list(names), ARRAY(Text)), row.coefficients)
            .table_valued("name", "value", with_ordinality="position")
            .render_derived()
        )
        bit = literal(1, BigInteger).bitwise_lshift(
            cast(values.c.position, Integer) + shift - 1
        )
        used_values = (
            select(func.jsonb_object_agg(values.c.name, values.c.value))
            .where(row.used.bitwise_and(bit) != 0)
            .correlate(row.lo.table)
            .scalar_subquery()
        )
        selected = row.boundaries.op("||")(
            func.jsonb_build_object("values", used_values)
        )
        if definition.variables.selector is not None:
            selected = selected.op("||")(
                func.jsonb_build_object("selector", definition.variables.selector)
            )
        details = details.op("||")(
            case(
                (
                    row.used.bitwise_rshift(literal(shift, Integer)) != 0,
                    func.jsonb_build_object("variables", selected),
                ),
                else_=literal("{}", JSONB),
            )
        )
    return func.jsonb_build_object("virtual", details)


def requested_fields(node):
    if node.select is None or [item.name for item in node.select.identifiers] == ["*"]:
        return [
            "@iot.id",
            "phenomenonTime",
            "result",
            "resultTime",
            "resultQuality",
            "validTime",
            "parameters",
            "Datastream@iot.navigationLink",
            "FeatureOfInterest@iot.navigationLink",
        ]
    fields = []
    for item in node.select.identifiers:
        name = item.name
        if name in {"Datastream", "FeatureOfInterest"}:
            name += "@iot.navigationLink"
        if name in {"@iot.selfLink", "selfLink", "Commit", "Commit@iot.navigationLink"}:
            continue
        if name not in FIELDS and name not in {
            "Datastream@iot.navigationLink",
            "FeatureOfInterest@iot.navigationLink",
            "parameters",
        }:
            raise BadRequest(
                f"Unsupported virtual Observation projection field: {name}."
            )
        fields.append("@iot.id" if name == "id" else name)
    return list(dict.fromkeys(fields))


def order_for(relation, node):
    attributes, orders = [], []
    if node.orderby:
        for item in node.orderby.identifiers:
            field = FIELDS.get(item.identifier)
            if field is None:
                raise BadRequest(
                    f"Unsupported virtual Observation sort field: {item.identifier}."
                )
            attributes.append([relation.c[field]])
            orders.append(item.order)
    return get_orderby_attr(
        attributes + [[relation.c.lo, relation.c.hi, relation.c.id]], orders + ["asc"]
    )


async def read_observations(
    connection, stream_id, config, full_path, options, *, origin=HOSTNAME
):
    for option in options:
        if option not in OPTIONS:
            raise BadRequest(f"Unsupported virtual Observation query option: {option}.")
    try:
        node = STA2REST.parse_query_options(full_path.partition("?")[2])
        definition = parse_definition(config)
        predicate = (
            ODataParser().parse(ODataLexer().tokenize(node.filter.filter))
            if node.filter
            else None
        )
    except (ValueError, SyntaxError, ODataException) as exc:
        raise BadRequest(str(exc)) from exc
    fields = requested_fields(node)
    top = node.top.count if node.top else TOP_VALUE
    skip = node.skip.count if node.skip else 0
    if not 0 <= top <= 10_000 or not 0 <= skip <= 2**63 - 1:
        raise BadRequest(
            "Virtual paging requires $top between 0 and 10000 and a nonnegative $skip."
        )
    available = await source_rows(connection, definition.sources)
    unrestricted = "parameters" in fields and await connection.fetchval(
        "SELECT NOT row_security_active('sensorthings.\"Datastream\"'::regclass)"
    )
    scans = source_scans(definition, available, predicate)
    duplicate = select(
        or_(
            *[
                select(scan.c.lo)
                .group_by(scan.c.lo, scan.c.hi)
                .having(func.count() > 1)
                .exists()
                for scan in scans
            ]
        )
    )
    if await execute(connection, duplicate, scalar=True):
        raise Conflict("A virtual source contains duplicate phenomenonTime keys.")

    aligned = align(scans)
    response = {"value": []}
    count_requested = node.count and node.count.value
    count_from_alignment = predicate is None or time_only(predicate)
    if count_requested and count_from_alignment:
        count = select(func.count()).select_from(aligned)
        if predicate is not None:
            count = count.where(VirtualFilter(aligned).visit(predicate))
        response["@iot.count"] = await execute(connection, count, scalar=True)
    if top == 0 and (not count_requested or count_from_alignment):
        return response

    names = referenced_variables(definition)
    projected = projection(
        definition, aligned, names, predicate, top > 0 and "parameters" in fields
    )
    condition = (
        VirtualFilter(projected).visit(predicate)
        if predicate is not None
        else literal(True)
    )
    if count_requested and not count_from_alignment:
        count = select(func.count()).select_from(projected).where(condition)
        response["@iot.count"] = await execute(connection, count, scalar=True)
    if top == 0:
        return response
    page = (
        select(projected)
        .where(condition)
        .order_by(*order_for(projected, node))
        .offset(skip)
        .limit(top + 1)
        .subquery()
    )
    row = page.c
    plain_fields = {
        "@iot.id": row.id,
        "result": row.result,
        "resultTime": time_json(row.result_time),
        "resultQuality": row.quality,
        "validTime": row.valid_time,
        "phenomenonTime": case(
            (row.lo == row.hi, time_json(row.lo)),
            else_=time_json(row.lo) + "/" + time_json(row.hi),
        ),
        "Datastream@iot.navigationLink": literal(
            f"{BASE_URL}/Datastreams({stream_id})"
        ),
    }
    items = []
    from_ = page
    for field in fields:
        if field == "FeatureOfInterest@iot.navigationLink":
            continue
        value = (
            provenance(row, stream_id, definition, available, unrestricted, names)
            if field == "parameters"
            else plain_fields[field]
        )
        items.extend([field, value])
    json_row = func.jsonb_build_object(*items)
    if "FeatureOfInterest@iot.navigationLink" in fields:
        from_ = page.outerjoin(FOI, FOI.c.id == row.foi)
        json_row = json_row.op("||")(
            case(
                (
                    FOI.c.id.is_not(None),
                    func.jsonb_build_object(
                        "FeatureOfInterest@iot.navigationLink",
                        func.concat(BASE_URL, "/FeaturesOfInterest(", FOI.c.id, ")"),
                    ),
                ),
                else_=cast(literal("{}"), JSONB),
            )
        )
    records = await execute(
        connection, select(json_row).select_from(from_).order_by(*order_for(page, node))
    )
    response["value"] = [
        json.loads(record[0]) if isinstance(record[0], str) else record[0]
        for record in records[:top]
    ]
    if len(records) > top:
        response["@iot.nextLink"] = build_nextLink(full_path, len(records), origin=origin)
    return response

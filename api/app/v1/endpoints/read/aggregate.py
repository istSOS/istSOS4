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

"""GET /Datastreams(id)/Aggregates: aggregation service results shaped like Observations.

Reads the six aggregation.observations_* tables directly. $func picks the
statistic returned as "result" (count = values used by the other statistics),
$interval the table. phenomenonTime is the bucket end or start, as the
configuration "label" says (right = end, left = start), and $filter/$orderby
on phenomenonTime use the same instant; both bounds are in parameters. Times
are returned with the UTC offset of the configuration. A NULL statistic (a
bucket that does not meet the constraints) becomes -999.9; an event bucket
without events is 0. Validity is in resultQuality.

Like the other entities, the page is built as JSON by PostgreSQL, with only
the $select fields: Python returns the text without touching the rows.
"""

import json
from typing import Annotated

from app import ANONYMOUS_VIEWER, AUTHORIZATION, TOP_VALUE
from app.db.asyncpg_db import get_pool
from app.sta2rest.odata_query import ast
from app.sta2rest.odata_query.grammar import ODataLexer, ODataParser
from app.utils.utils import build_nextLink
from app.v1.endpoints.aggregation_functions import (
    MAX_ID,
    base_url,
    ensure_configuration_available,
    parse_sampling_frequency,
    skipped_interval,
)
from app.v1.endpoints.exceptions import BadRequest, NotFound
from app.v1.endpoints.functions import set_role
from dateutil.parser import isoparse
from fastapi import APIRouter, Depends, Header, Path, Request
from fastapi.responses import Response

from .query_parameters import AggregateQueryParams, get_aggregate_query_params

v1 = APIRouter(tags=["Aggregates"])

user = Header(default=None, include_in_schema=False)
if AUTHORIZATION and not ANONYMOUS_VIEWER:
    from app.oauth import get_current_user

    user = Depends(get_current_user)

# Identifiers interpolated into SQL come only from these constant mappings.
INTERVALS = {
    "PT10M": "observations_10min",
    "PT1H": "observations_1hour",
    "P1D": "observations_1day",
    "P7D": "observations_7days",
    "P1M": "observations_1month",
    "P1Y": "observations_1year",
}
FUNCTIONS = {
    "sum": "sum_value",
    "avg": "avg_value",
    "min": "min_value",
    "max": "max_value",
    "count": "count_value",
}
# Bucket bound used as phenomenonTime, by configuration label.
LABEL_COLUMNS = {"right": "bucket_end", "left": "bucket_start"}
OUTPUT = (
    "phenomenonTime",
    "resultTime",
    "result",
    "resultQuality",
    "parameters",
    "Datastream@iot.navigationLink",
)
ALLOWED = {
    "$func",
    "$interval",
    "$filter",
    "$orderby",
    "$top",
    "$skip",
    "$count",
    "$select",
}
COMPARATORS = {
    ast.Eq: "=",
    ast.NotEq: "<>",
    ast.Lt: "<",
    ast.LtE: "<=",
    ast.Gt: ">",
    ast.GtE: ">=",
}
REVERSED = {
    ast.Eq: ast.Eq,
    ast.NotEq: ast.NotEq,
    ast.Lt: ast.Gt,
    ast.LtE: ast.GtE,
    ast.Gt: ast.Lt,
    ast.GtE: ast.LtE,
}
TIME_FIELDS = {"phenomenonTime", "resultTime"}


def result_expression(function):
    """SQL of the result: NULL (bucket not valid) becomes -999.9; empty event buckets are stored as 0."""
    # count_value is BIGINT: cast it, or COALESCE with -999.9 would return a NUMERIC.
    return f"COALESCE({FUNCTIONS[function]}::double precision, -999.9)"


def field_expressions(function, label="right"):
    """SQL of each field usable in $filter and $orderby."""
    return {
        "phenomenonTime": LABEL_COLUMNS[label],
        "resultTime": "calculated_at",
        "result": result_expression(function),
        "resultQuality": "result_quality",
    }


class FilterSQL:
    """Translate a parsed OData $filter into SQL with $n parameters.

    Parameters are numbered from $2: $1 is the Datastream id.
    """

    def __init__(self, fields, params):
        self.fields = fields
        self.params = params

    def parameter(self, value):
        self.params.append(value)
        return f"${len(self.params) + 1}"

    def visit(self, node):
        if isinstance(node, ast.BoolOp):
            operator = "AND" if isinstance(node.op, ast.And) else "OR"
            return f"({self.visit(node.left)} {operator} {self.visit(node.right)})"
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return f"(NOT {self.visit(node.operand)})"
        if isinstance(node, ast.Compare):
            return self.compare(node)
        raise BadRequest(
            "Unsupported $filter expression: use comparisons on "
            f"{', '.join(self.fields)} joined by and/or/not."
        )

    def compare(self, node):
        left, right, comparator = node.left, node.right, type(node.comparator)
        if not isinstance(left, ast.Identifier) and isinstance(
            right, ast.Identifier
        ):
            left, right = right, left
            comparator = REVERSED.get(comparator, comparator)
        if (
            not isinstance(left, ast.Identifier)
            or left.name not in self.fields
        ):
            raise BadRequest(
                f"$filter supports only: {', '.join(self.fields)}."
            )
        column = self.fields[left.name]
        if comparator is ast.In:
            if not isinstance(right, ast.List):
                raise BadRequest("'in' requires a list.")
            values = ", ".join(
                self.parameter(self.value(left.name, item))
                for item in right.val
            )
            return f"{column} IN ({values})"
        if comparator not in COMPARATORS:
            raise BadRequest("Unsupported comparison in $filter.")
        if isinstance(right, ast.Null):
            if comparator not in (ast.Eq, ast.NotEq):
                raise BadRequest("null can only be compared with eq or ne.")
            return (
                f"{column} IS {'NOT ' if comparator is ast.NotEq else ''}NULL"
            )
        return f"{column} {COMPARATORS[comparator]} {self.parameter(self.value(left.name, right))}"

    @staticmethod
    def value(field, node):
        if field in TIME_FIELDS:
            if not isinstance(node, (ast.DateTime, ast.String)):
                raise BadRequest(f"{field} must be compared with a datetime.")
            try:
                value = isoparse(node.val)
            except ValueError:
                raise BadRequest(
                    f"Invalid datetime for {field}: {node.val}"
                ) from None
            if value.tzinfo is None:
                raise BadRequest(
                    f"Datetime for {field} needs a timezone, e.g. Z."
                )
            return value
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
            return -FilterSQL.value(field, node.operand)
        if not isinstance(node, (ast.Integer, ast.Float)):
            raise BadRequest(f"{field} must be compared with a number.")
        return float(node.py_val) if field == "result" else int(node.py_val)


def parse_filter(text, fields, params):
    try:
        tree = ODataParser().parse(ODataLexer().tokenize(text))
    except Exception:
        raise BadRequest(f"Invalid $filter: {text}") from None
    return FilterSQL(fields, params).visit(tree)


def parse_orderby(text, fields):
    terms = []
    for part in text.split(","):
        words = part.split()
        if not words or len(words) > 2 or words[0] not in fields:
            raise BadRequest(
                f"$orderby supports only: {', '.join(fields)} [asc|desc]."
            )
        direction = words[1].lower() if len(words) == 2 else "asc"
        if direction not in ("asc", "desc"):
            raise BadRequest("$orderby direction must be asc or desc.")
        terms.append(f"{fields[words[0]]} {direction.upper()}")
    return terms


def parse_non_negative(params, name, default):
    raw = params.get(name)
    if raw is None:
        return default
    if not raw.isdigit():
        raise BadRequest(f"{name} must be a non-negative integer.")
    return int(raw)


def parse_request(params, label="right"):
    """Validate the query parameters; return the pieces of the SQL query.

    label (right or left) selects the bucket bound used as phenomenonTime.
    """
    unsupported = sorted(
        key for key in params if key.startswith("$") and key not in ALLOWED
    )
    if unsupported:
        raise BadRequest(
            f"Unsupported parameters for Aggregates: {', '.join(unsupported)} "
            "($expand, $as_of and $from_to are not available)."
        )
    function, interval = params.get("$func"), params.get("$interval")
    if function not in FUNCTIONS:
        raise BadRequest(f"$func is required: one of {', '.join(FUNCTIONS)}.")
    if interval not in INTERVALS:
        raise BadRequest(
            f"$interval is required: one of {', '.join(INTERVALS)}."
        )
    count = params.get("$count", "false").lower()
    if count not in ("true", "false"):
        raise BadRequest("$count must be true or false.")
    select = OUTPUT
    if params.get("$select"):
        # dict.fromkeys: a field named twice is returned once
        select = tuple(
            dict.fromkeys(
                name.strip() for name in params["$select"].split(",")
            )
        )
        unknown = [name for name in select if name not in OUTPUT]
        if unknown:
            raise BadRequest(f"$select supports only: {', '.join(OUTPUT)}.")
    fields = field_expressions(function, label)
    filter_params = []
    where = (
        parse_filter(params["$filter"], fields, filter_params)
        if params.get("$filter")
        else None
    )
    order = (
        parse_orderby(params["$orderby"], fields)
        if params.get("$orderby")
        else []
    )
    return {
        "interval": interval,
        "table": INTERVALS[interval],
        "function": function,
        "integer_result": function == "count",
        "result": fields["result"],
        "where": where,
        "filter_params": filter_params,
        "order": order + [f"{LABEL_COLUMNS[label]} ASC"],
        "top": parse_non_negative(params, "$top", TOP_VALUE),
        "skip": parse_non_negative(params, "$skip", 0),
        "count": count == "true",
        "select": select,
    }


def offset_text(offset_minutes):
    """UTC offset as datetime.isoformat() writes it: +01:00, -05:30, +00:00."""
    sign = "-" if offset_minutes < 0 else "+"
    hours, minutes = divmod(abs(int(offset_minutes)), 60)
    return f"{sign}{hours:02d}:{minutes:02d}"


def time_sql(column, offset_minutes, bucket_timezone_parameter=None):
    """SQL text of an instant in the configured timezone, like datetime.isoformat().

    2026-11-30T11:00:00+01:00; microseconds (.123456) only when not zero.
    """
    if bucket_timezone_parameter is not None:
        local = f"({column} AT TIME ZONE {bucket_timezone_parameter})"
        offset_seconds = (
            f"floor(extract(epoch FROM ({local} - "
            f"({column} AT TIME ZONE 'UTC'))))::integer"
        )
        suffix = (
            f"(CASE WHEN {offset_seconds} < 0 THEN '-' ELSE '+' END"
            f" || lpad((abs({offset_seconds}) / 3600)::text, 2, '0')"
            f" || ':' || lpad(((abs({offset_seconds}) % 3600) / 60)::text, 2, '0')"
            f" || CASE WHEN abs({offset_seconds}) % 60 = 0 THEN ''"
            f" ELSE ':' || lpad((abs({offset_seconds}) % 60)::text, 2, '0') END)"
        )
        return (
            f"to_char({local}, 'YYYY-MM-DD\"T\"HH24:MI:SS')"
            f" || CASE WHEN extract(microseconds FROM {local})::bigint % 1000000 = 0"
            f" THEN '' ELSE to_char({local}, '.US') END"
            f" || {suffix}"
        )
    local = f"(({column} AT TIME ZONE 'UTC') + make_interval(mins => {int(offset_minutes)}))"
    return (
        f"to_char({local}, 'YYYY-MM-DD\"T\"HH24:MI:SS')"
        f" || CASE WHEN extract(microseconds FROM {local})::bigint % 1000000 = 0"
        f" THEN '' ELSE to_char({local}, '.US') END"
        f" || '{offset_text(offset_minutes)}'"
    )


def clean_sql(expression):
    """SQL dropping binary floating-point noise (8.799999999999997 -> 8.8): 12 significant digits.

    Plain double precision arithmetic: x rounded at 10^-scale, scale = 11 - floor(log10|x|).
    0 and values too small for an exact power of ten (scale > 22) are returned as they are.
    """
    scale = f"(11 - floor(log(abs({expression}))))"
    return (
        f"CASE WHEN ({expression}) = 0 OR {scale} > 22 THEN ({expression}) "
        f"WHEN {scale} >= 0 THEN round(({expression}) * 10 ^ {scale}) / 10 ^ {scale} "
        f"ELSE round(({expression}) / 10 ^ (-{scale})) * 10 ^ (-{scale}) END"
    )


def result_sql(function):
    """JSON of the result: -999.9 for a bucket not valid; count as an integer (6, not 6.0)."""
    if function == "count":
        return (
            "CASE WHEN count_value IS NULL THEN to_json(-999.9::double precision) "
            "ELSE to_json(count_value) END"
        )
    return clean_sql(result_expression(function))


def item_sql(
    select,
    function,
    label,
    offset_minutes,
    link_parameter,
    bucket_timezone_parameter=None,
):
    """json_build_object of one bucket shaped like an Observation, with only the $select fields.

    Keys come from OUTPUT (validated by parse_request), in the $select order.
    """
    parameters = (
        "json_build_object("
        f"'bucketStart', {time_sql('bucket_start', offset_minutes, bucket_timezone_parameter)}, "
        f"'bucketEnd', {time_sql('bucket_end', offset_minutes, bucket_timezone_parameter)}, "
        f"'evaluatedUntil', {time_sql('evaluated_until', offset_minutes, bucket_timezone_parameter)}, "
        # The bucket is still being filled: values can change in later runs.
        "'open', evaluated_until < bucket_end, "
        "'countTotal', count_total, "
        "'countNumeric', count_numeric, "
        "'countAccepted', count_accepted, "
        "'expectedCount', expected_count, "
        f"'coverage', {clean_sql('coverage')}, "
        "'maxGap', max_gap)"
    )
    fields = {
        "phenomenonTime": time_sql(
            LABEL_COLUMNS[label], offset_minutes, bucket_timezone_parameter
        ),
        "resultTime": time_sql(
            "calculated_at", offset_minutes, bucket_timezone_parameter
        ),
        "result": result_sql(function),
        "resultQuality": "result_quality",
        "parameters": parameters,
        "Datastream@iot.navigationLink": f"{link_parameter}::text",
    }
    pairs = ", ".join(f"'{key}', {fields[key]}" for key in select)
    return f"json_build_object({pairs})"


def page_sql(query, item, table, where):
    """SQL returning one page as JSON text and whether there is more.

    Reads top + 1 rows: the extra one only tells that a next page exists.
    """
    sort = [term.rsplit(" ", 1) for term in query["order"]]
    sort_columns = ", ".join(
        f"{expression} AS sort_{index}"
        for index, (expression, _) in enumerate(sort)
    )
    sort_order = ", ".join(
        f"sort_{index} {direction}"
        for index, (_, direction) in enumerate(sort)
    )
    return f"""
        WITH page AS (
            SELECT {item} AS item, {sort_columns}
            FROM {table}
            WHERE {where}
            ORDER BY {', '.join(query['order'])}
            LIMIT {query['top'] + 1} OFFSET {query['skip']}
        ), numbered AS (
            SELECT item, row_number() OVER (ORDER BY {sort_order}) AS position FROM page
        )
        SELECT COALESCE(
                   json_agg(item ORDER BY position) FILTER (WHERE position <= {query['top']}),
                   '[]'::json
               )::text AS value,
               count(*) > {query['top']} AS more
        FROM numbered
        """


def check_interval(datastream_id, configuration, interval):
    """400 when the service does not aggregate interval for this Datastream."""
    properties = configuration["properties"]
    if isinstance(properties, str):
        properties = json.loads(properties)
    frequency = (properties or {}).get("samplingFrequency")
    if skipped_interval(
        configuration["mode"], parse_sampling_frequency(frequency), interval
    ):
        raise BadRequest(
            f"Datastream {datastream_id} has samplingFrequency {frequency}: "
            f"it is not aggregated on {interval} (each bucket would hold at "
            "most one value). Read its Observations or use a longer $interval."
        )


@v1.get(
    "/Datastreams({datastream_id})/Aggregates",
    summary="Get aggregated values of a Datastream",
    description=(
        "Results of the aggregation service, shaped like Observations. Required: "
        "$func (sum, avg, min, max, count) and $interval (PT10M, PT1H, P1D, P7D, "
        "P1M, P1Y). count is the number of values used by the other statistics. "
        "phenomenonTime is the bucket end (label right, default) or start (label "
        "left); parameters has both bounds and the counters. Times use "
        "bucketTimezone when configured, otherwise utcOffsetMinutes. Supports "
        "$filter (phenomenonTime, resultTime, "
        "result, resultQuality), $orderby, $top, $skip, $count, $select. A bucket "
        "that does not meet the constraints is -999.9 (an event bucket without events "
        "is 0); parameters.open marks buckets still being filled. A sampled "
        "Datastream is not aggregated on intervals not longer than its "
        "samplingFrequency (400)."
    ),
)
async def get_datastream_aggregates(
    request: Request,
    datastream_id: Annotated[int, Path(ge=1, le=MAX_ID)],
    current_user=user,
    pool=Depends(get_pool),
    # Documents the parameters in Swagger; parse_request validates the raw query.
    params: AggregateQueryParams = Depends(get_aggregate_query_params),
):
    """Aggregated values of one Datastream for one statistic and interval."""
    query = parse_request(
        request.query_params
    )  # 400 before touching the database

    async with pool.acquire() as connection, connection.transaction():
        # The configuration is reserved to the administrator: read before switching role.
        await ensure_configuration_available(connection)
        configuration = await connection.fetchrow(
            "SELECT c.label, c.utc_offset_minutes, c.bucket_timezone, c.mode, d.properties "
            "FROM aggregation.datastream_configuration c "
            'LEFT JOIN sensorthings."Datastream" d ON d.id = c.datastream_id '
            "WHERE c.datastream_id=$1;",
            datastream_id,
        )
        if current_user is not None:
            await set_role(connection, current_user)
        elif ANONYMOUS_VIEWER:
            await set_role(connection, {"username": "guest"})
        # Runs with the caller's role: a Datastream they cannot see is not found.
        if not await connection.fetchval(
            'SELECT EXISTS (SELECT 1 FROM sensorthings."Datastream" WHERE id=$1);',
            datastream_id,
        ):
            raise NotFound(f"Datastream {datastream_id} not found.")
        if configuration is None:
            raise NotFound(
                f"No aggregation configured for Datastream {datastream_id}."
            )
        check_interval(datastream_id, configuration, query["interval"])
        label = configuration["label"]
        offset_minutes = configuration["utc_offset_minutes"]
        bucket_timezone = configuration["bucket_timezone"]
        if label != "right":
            query = parse_request(request.query_params, label)
        where = "datastream_id = $1" + (
            f" AND {query['where']}" if query["where"] else ""
        )
        params = [datastream_id, *query["filter_params"]]
        table = f"aggregation.{query['table']}"
        timezone_parameter = None
        if bucket_timezone is not None and any(
            field in query["select"]
            for field in ("phenomenonTime", "resultTime", "parameters")
        ):
            params.append(bucket_timezone)
            timezone_parameter = f"${len(params)}"
        item = item_sql(
            query["select"],
            query["function"],
            label,
            offset_minutes,
            f"${len(params) + 1}",
            timezone_parameter,
        )
        # The link is a query parameter only when $select asks for it.
        link = (
            [f"{base_url()}/Datastreams({datastream_id})"]
            if "Datastream@iot.navigationLink" in query["select"]
            else []
        )
        # The page is built as JSON by PostgreSQL, like the other entities.
        page = await connection.fetchrow(
            page_sql(query, item, table, where), *params, *link
        )
        total = (
            await connection.fetchval(
                f"SELECT count(*) FROM {table} WHERE {where}", *params
            )
            if query["count"]
            else None
        )
        # SET ROLE survives the commit and the pool reset: give the connection back clean.
        await connection.execute("RESET ROLE;")

    parts = []
    if total is not None:
        parts.append(f'"@iot.count":{total}')
    parts.append(f'"value":{page["value"]}')
    if page["more"]:
        full_path = request.url.path + (
            f"?{request.url.query}" if request.url.query else ""
        )
        next_link = build_nextLink(full_path, query["top"] + 1)
        if next_link:
            parts.append(f'"@iot.nextLink":{json.dumps(next_link)}')
    return Response(
        content="{" + ",".join(parts) + "}", media_type="application/json"
    )

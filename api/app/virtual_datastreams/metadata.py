"""Compute current virtual Datastream metadata from caller-visible Datastreams."""

from app.models.datastream import Datastream
from sqlalchemy import BigInteger, Numeric, case, cast, func, literal, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import visitors

FIELDS = {"phenomenonTime", "resultTime", "observedArea"}


def effective_metadata(statement):
    base = Datastream.__table__
    source = base.alias("virtual_metadata_source")

    def replace(attr):
        if getattr(attr, "table", None) is not base or attr.name not in FIELDS:
            return None
        properties = cast(base.c.properties, JSONB)
        entries = properties["virtual"]["sources"]
        array = case(
            (func.jsonb_typeof(entries) == "array", entries),
            else_=cast(literal("[]"), JSONB),
        )
        configured = func.jsonb_array_elements(array).table_valued("value").alias()
        source_id = configured.c.value.op("->>")(literal("datastreamId"))
        # Guard the cast for legacy JSON that predates the reservation of properties.virtual.
        number = case(
            (source_id.op("~")(literal("^[0-9]{1,19}$")), cast(source_id, Numeric))
        )
        identifier = case((number <= 2**63 - 1, cast(number, BigInteger)))
        column = source.c[attr.name]
        aggregate = (
            func.ST_Union(column)
            if attr.name == "observedArea"
            else func.range_merge(func.range_agg(column))
        )
        derived = (
            select(aggregate)
            .select_from(configured.join(source, source.c.id == identifier))
            .where(
                ~func.coalesce(
                    cast(source.c.properties, JSONB).has_key("virtual"), False
                )
            )
            .correlate(base)
            .scalar_subquery()
        )
        return case(
            (
                (func.jsonb_typeof(properties) == "object")
                & properties.has_key("virtual"),
                derived,
            ),
            else_=attr,
        )

    return visitors.replacement_traverse(statement, {}, replace)

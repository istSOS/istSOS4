"""Attach a caller-visible variable lookup to the aligned Observation relation."""

import json
from bisect import bisect_right
from itertools import pairwise

from sqlalchemy import DateTime, Double, Integer, and_, column, func, literal, or_, select
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from .expression import usable_source_value

TIME = DateTime(timezone=True)


def disjoint_starts(intervals):
    """Return searchable starts if distinct windows partition this axis."""
    windows = sorted(set(intervals), key=lambda bounds: (bounds[0] is not None, bounds[0]))
    if any(
        end is None or start is None or end > start
        for (_, end), (start, _) in pairwise(windows)
    ):
        return []
    return [start for start, _ in windows if start is not None]


def lookup(aligned, rows, names, selector, provenance):
    lo = aligned.c.lo
    x = aligned.c[f"value{selector}"] if selector is not None else None
    temporal = disjoint_starts((row.start, row.end) for row in rows)
    numerical = (
        disjoint_starts((row.lower, row.upper) for row in rows) if x is not None else []
    )
    # Use a hashable key for disjoint windows. The exact predicates below still
    # handle gaps and mixed time/value rectangles.
    if len(numerical) > len(temporal):
        starts, axis, datatype, bound = numerical, x, Double, "lower"
    else:
        starts, axis, datatype, bound = temporal, lo, TIME, "start"

    fields = [
        column("start_time", TIME),
        column("stop_time", TIME),
        column("lower_bound", Double),
        column("upper_bound", Double),
        column("coefficients", ARRAY(Double)),
    ]
    if len(starts) > 1:
        fields.append(column("bucket", Integer))
    if provenance:
        fields.append(column("boundaries", JSONB))
    records = []
    for row in rows:
        start = row.start.isoformat() if row.start is not None else None
        stop = row.end.isoformat() if row.end is not None else None
        record = {
            "start_time": start,
            "stop_time": stop,
            "lower_bound": row.lower,
            "upper_bound": row.upper,
            "coefficients": [row.values[name] for name in names],
        }
        if len(starts) > 1:
            first = getattr(row, bound)
            record["bucket"] = 0 if first is None else bisect_right(starts, first)
        if provenance:
            record["boundaries"] = {
                "validFrom": start,
                "validTo": stop,
                "lower": row.lower,
                "upper": row.upper,
            }
        records.append(record)
    typed = func.jsonb_to_recordset(
        literal(json.dumps(records, separators=(",", ":")), JSONB)
    ).table_valued(*fields).render_derived(with_types=True)
    candidates = select(typed).cte().prefix_with("MATERIALIZED")
    c = candidates.c
    condition = and_(
        or_(c.start_time.is_(None), c.start_time <= lo),
        or_(c.stop_time.is_(None), lo < c.stop_time),
    )
    if x is not None:
        condition = and_(
            condition,
            usable_source_value(x),
            or_(c.lower_bound.is_(None), c.lower_bound <= x),
            or_(c.upper_bound.is_(None), x < c.upper_bound),
        )
    if len(starts) > 1:
        condition = condition & (
            c.bucket == func.width_bucket(axis, literal(starts, ARRAY(datatype)))
        )
    selected = [c.coefficients]
    if provenance:
        selected.append(c.boundaries)
    return select(aligned, *selected).select_from(
        aligned.outerjoin(candidates, condition)
    ).subquery()

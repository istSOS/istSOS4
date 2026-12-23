import pytest
from app.virtual_datastreams.configuration import parse_definition


def definition(*expressions):
    return {
        "sources": [
            {"alias": "T", "datastreamId": 1},
            {"alias": "P", "datastreamId": 2},
        ],
        "expressions": list(expressions),
    }


def test_source_order_open_bounds_and_gap():
    configured = parse_definition(
        definition(
            {"validTo": "2026-01-01T00:00:00Z", "expression": "T + P"},
            {
                "validFrom": "2026-02-01T00:00:00Z",
                "expression": "T / P if P != 0 else None",
            },
        )
    )
    assert [(source.alias, source.id) for source in configured.sources] == [
        ("T", 1),
        ("P", 2),
    ]
    assert configured.formulas[0].start is None
    assert configured.formulas[1].end is None
    assert configured.formulas[0].end < configured.formulas[1].start


@pytest.mark.parametrize(
    "expression",
    [
        "T.__class__",
        "T[0]",
        "T + X",
        "int(T)",
        "T; SELECT 1",
        "1e400",
        "True",
        "T if 1 else P",
        "sum(T, P)",
        "P and T",
        "sqrt(T, P)",
    ],
)
def test_reject_unsupported_expression(expression):
    with pytest.raises(ValueError):
        parse_definition(definition({"expression": expression}))


@pytest.mark.parametrize(
    "sources",
    [
        [{"alias": "pi", "datastreamId": 1}],
        [{"alias": "P", "datastreamId": 1}, {"alias": "P", "datastreamId": 2}],
        [{"alias": "ü", "datastreamId": 1}],
        [{"alias": "P", "datastreamId": True}],
        [],
    ],
)
def test_invalid_sources(sources):
    config = definition({"expression": "1"})
    config["sources"] = sources
    with pytest.raises(ValueError):
        parse_definition(config)


def test_reject_overlapping_or_naive_intervals():
    with pytest.raises(ValueError, match="overlap"):
        parse_definition(
            definition(
                {"validTo": "2026-02-01T00:00:00Z", "expression": "T"},
                {"validFrom": "2026-01-01T00:00:00Z", "expression": "P"},
            )
        )
    with pytest.raises(ValueError, match="offset-aware"):
        parse_definition(definition({"validFrom": "2026-01-01", "expression": "T"}))


def variable_definition(rows, expression="T + A", **table):
    return {
        **definition({"expression": expression}),
        "variables": {"rows": rows, **table},
    }


def test_large_variable_table_and_namespace():
    rows = [
        {"lower": index, "upper": index + 1, "values": {"A": index, "B": 2}}
        for index in reversed(range(127))
    ]
    config = {**variable_definition(rows, selector="P"), "resultPrecision": 10**50}
    parsed = parse_definition(config)
    assert parsed.variables.selector == "P"
    assert len(parsed.variables.rows) == 127
    assert parsed.variables.rows[-1].values == {"A": 0, "B": 2}
    assert parsed.result_precision == 10**50
    names = {f"v{index}": index for index in range(260)}
    assert len(parse_definition(variable_definition([{"values": {**names, "A": 1}}])).variables.rows[0].values) == 261


def test_temporal_and_numerical_overlap_validation():
    end = "2007-01-01T00:00:00+01:00"
    same = "2006-12-31T23:00:00Z"
    rows = [
        {"validTo": end, "upper": 2, "values": {"A": 2}},
        {"validTo": end, "lower": 2, "values": {"A": 3}},
        {"validFrom": same, "values": {"A": 4}},
    ]
    assert len(parse_definition(variable_definition(rows, selector="P")).variables.rows) == 3
    rows[1]["lower"] = 1
    with pytest.raises(ValueError, match="overlap"):
        parse_definition(variable_definition(rows, selector="P"))
    rows[1]["lower"] = 2
    rows[-1]["validFrom"] = "2006-12-31T22:59:59Z"
    with pytest.raises(ValueError, match="overlap"):
        parse_definition(variable_definition(rows, selector="P"))


@pytest.mark.parametrize("name", ["T", "P", "pi", "e", "mean", "sqrt", "if", "a-b", "α"])
def test_invalid_variable_name(name):
    with pytest.raises(ValueError, match="names"):
        parse_definition(variable_definition([{"values": {name: 1}}]))


@pytest.mark.parametrize("value", ["1", True, None, float("inf"), float("nan"), 10**1000])
def test_invalid_variable_value(value):
    with pytest.raises(ValueError, match="finite"):
        parse_definition(variable_definition([{"values": {"A": value}}]))


@pytest.mark.parametrize("precision", [-1, 1.0, True, None, "4"])
def test_invalid_result_precision(precision):
    with pytest.raises(ValueError, match="non-negative integer"):
        parse_definition({**definition({"expression": "T"}), "resultPrecision": precision})


@pytest.mark.parametrize(
    "rows, table, reason",
    [
        ([], {}, "nonempty rows"),
        ([{"values": {"A": 1}}], {"selector": "X"}, "source alias"),
        ([{"values": {"A": 1}}], {"selector": False}, "source alias"),
        ([{"lower": 2, "values": {"A": 1}}], {}, "require a selector"),
        ([{"lower": 2, "upper": 2, "values": {"A": 1}}], {"selector": "T"}, "increasing"),
        ([{"lower": 3, "upper": 2, "values": {"A": 1}}], {"selector": "T"}, "increasing"),
        ([{"validFrom": "2026-01-02T00:00Z", "validTo": "2026-01-01T00:00Z", "values": {"A": 1}}], {}, "increasing"),
        ([{"upperInclusive": True, "values": {"A": 1}}], {}, "row"),
        ([{"values": {"A": 1}}, {"values": {"B": 2}}], {}, "same names"),
    ],
)
def test_invalid_variable_table(rows, table, reason):
    with pytest.raises(ValueError, match=reason):
        parse_definition(variable_definition(rows, **table))

from datetime import UTC, datetime, timedelta, timezone

import pytest
from app.v1.endpoints import aggregation_functions
from app.v1.endpoints.exceptions import BadRequest
from app.v1.endpoints.read import aggregate


def parse(**params):
    return aggregate.parse_request(
        {"$func": "sum", "$interval": "PT1H", **params}
    )


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"$func": "sum"},
        {"$interval": "PT1H"},
        {"$func": "median", "$interval": "PT1H"},
        {"$func": "sum", "$interval": "PT2H"},
    ],
)
def test_func_and_interval_are_required_and_closed_lists(params):
    with pytest.raises(BadRequest):
        aggregate.parse_request(params)


@pytest.mark.parametrize(
    "name", ["$expand", "$as_of", "$from_to", "$resultFormat"]
)
def test_unsupported_parameters_are_rejected(name):
    with pytest.raises(BadRequest):
        parse(**{name: "x"})


def test_interval_selects_table_and_func_selects_result():
    query = parse(**{"$interval": "P1D", "$func": "count"})
    assert query["interval"] == "P1D"
    assert query["table"] == "observations_1day"
    assert query["result"] == "COALESCE(count_value::double precision, -999.9)"
    assert query["integer_result"] is True


def test_missing_values_become_minus_999():
    assert (
        parse(**{"$func": "avg"})["result"]
        == "COALESCE(avg_value::double precision, -999.9)"
    )


def test_label_left_uses_the_bucket_start():
    query = aggregate.parse_request(
        {
            "$func": "sum",
            "$interval": "PT1H",
            "$filter": "phenomenonTime ge 2026-11-16T00:00:00Z",
            "$orderby": "phenomenonTime desc",
        },
        "left",
    )
    assert query["where"] == "bucket_start >= $2"
    assert query["order"] == ["bucket_start DESC", "bucket_start ASC"]


def test_phenomenon_time_filter_compares_bucket_end():
    query = parse(
        **{
            "$filter": "phenomenonTime ge 2026-11-16T00:00:00Z and result gt 0.5"
        }
    )
    assert query["where"].startswith(
        "(bucket_end >= $2 AND COALESCE(sum_value::double precision,"
    )
    assert query["where"].endswith("> $3)")
    assert query["filter_params"] == [datetime(2026, 11, 16, tzinfo=UTC), 0.5]


def test_reversed_comparison_and_not_and_in():
    query = parse(
        **{"$filter": "not (2 lt resultQuality) or resultQuality in (1, 3)"}
    )
    assert (
        query["where"]
        == "((NOT result_quality > $2) OR result_quality IN ($3, $4))"
    )
    assert query["filter_params"] == [2, 1, 3]


@pytest.mark.parametrize(
    "expression",
    [
        "phenomenonTime ge 2026-11-16T00:00:00",  # no timezone
        "phenomenonTime ge 5",
        "result gt '2026-11-16T00:00:00Z'",
        "id eq 1",
        "Datastream/id eq 1",
        "year(phenomenonTime) eq 2026",
        "result gt",
    ],
)
def test_invalid_filters_are_rejected(expression):
    with pytest.raises(BadRequest):
        parse(**{"$filter": expression})


def test_orderby_select_top_skip_count():
    query = parse(
        **{
            "$orderby": "result desc,phenomenonTime",
            "$select": "phenomenonTime,result",
            "$top": "10",
            "$skip": "20",
            "$count": "true",
        }
    )
    assert query["order"][0].endswith(" DESC") and query["order"][1:] == [
        "bucket_end ASC",
        "bucket_end ASC",
    ]
    assert query["select"] == ("phenomenonTime", "result")
    assert (query["top"], query["skip"], query["count"]) == (10, 20, True)


@pytest.mark.parametrize(
    "params",
    [
        {"$orderby": "id desc"},
        {"$select": "@iot.id"},
        {"$top": "-1"},
        {"$count": "yes"},
    ],
)
def test_invalid_paging_and_projection_are_rejected(params):
    with pytest.raises(BadRequest):
        parse(**params)


def test_offset_text_is_written_like_isoformat():
    for minutes in (60, 0, -300, -330, 345):
        expected = datetime(
            2026, 1, 1, tzinfo=timezone(timedelta(minutes=minutes))
        ).isoformat()[-6:]
        assert aggregate.offset_text(minutes) == expected


def test_item_has_only_the_selected_fields_in_order():
    sql = aggregate.item_sql(
        ("result", "phenomenonTime"), "avg", "right", 60, "$2"
    )
    assert sql.startswith("json_build_object('result', ")
    assert sql.index("'result'") < sql.index("'phenomenonTime'")
    for absent in ("resultTime", "parameters", "navigationLink", "coverage"):
        assert absent not in sql


def test_item_count_is_an_integer_and_label_picks_the_bound():
    count = aggregate.item_sql(("result",), "count", "right", 60, "$2")
    assert "to_json(count_value)" in count and "-999.9" in count
    left = aggregate.item_sql(("phenomenonTime",), "sum", "left", -300, "$2")
    assert (
        "bucket_start" in left
        and "bucket_end" not in left
        and "-05:00" in left
    )


def test_page_reads_one_row_more_than_top_and_keeps_the_order():
    query = parse(**{"$orderby": "result desc", "$top": "10", "$skip": "20"})
    sql = aggregate.page_sql(
        query,
        "json_build_object()",
        "aggregation.observations_1hour",
        "datastream_id = $1",
    )
    assert "LIMIT 11 OFFSET 20" in sql
    assert "position <= 10" in sql and "count(*) > 10 AS more" in sql
    assert "sort_0 DESC, sort_1 ASC" in sql


def test_route_is_registered_before_the_catch_all():
    from app.v1 import api

    paths = list(api.v1.openapi()["paths"])
    assert any(
        path.endswith("/Datastreams({datastream_id})/Aggregates")
        for path in paths
    )


def test_query_parameter_dependency_resolves_and_missing_func_is_400():
    # Regression: a dependency parameter named "func" broke FastAPI's threadpool call (500).
    from app.db.asyncpg_db import get_pool
    from app.v1 import api
    from fastapi.testclient import TestClient

    api.v1.dependency_overrides[get_pool] = lambda: None
    try:
        response = TestClient(api.v1).get(
            "/Datastreams(1)/Aggregates?$interval=PT1H&$top=5"
        )
    finally:
        api.v1.dependency_overrides.pop(get_pool, None)
    assert response.status_code == 400
    assert "$func is required" in response.json()["message"]


@pytest.mark.parametrize(
    "mode, step, interval, skipped",
    [
        ("sampled", timedelta(minutes=10), "PT10M", True),
        ("sampled", timedelta(minutes=10), "PT1H", False),
        ("sampled", timedelta(minutes=5), "PT10M", False),
        ("sampled", timedelta(hours=1), "PT1H", True),
        ("sampled", timedelta(hours=1), "P1D", False),
        ("sampled", timedelta(days=7), "P7D", True),
        ("sampled", timedelta(days=7), "P1M", False),
        ("sampled", None, "PT10M", False),
        ("event", timedelta(minutes=10), "PT10M", False),
    ],
)
def test_skipped_interval_follows_the_sampling_frequency(
    mode, step, interval, skipped
):
    assert (
        aggregation_functions.skipped_interval(mode, step, interval) is skipped
    )


def test_check_interval_rejects_a_skipped_interval():
    configuration = {
        "mode": "sampled",
        "properties": '{"samplingFrequency": "PT10M"}',
    }
    with pytest.raises(BadRequest):
        aggregate.check_interval(1, configuration, "PT10M")
    aggregate.check_interval(1, configuration, "PT1H")
    aggregate.check_interval(
        1, {"mode": "sampled", "properties": None}, "PT10M"
    )

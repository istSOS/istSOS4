"""Rules of the /Aggregations configuration contract that need no database."""

from datetime import UTC, datetime, timedelta

import pytest
from app.db.asyncpg_db import get_pool
from app.v1 import api
from app.v1.endpoints import aggregation_functions as configurations
from app.v1.endpoints.exceptions import BadRequest, Forbidden
from fastapi.testclient import TestClient


def create(**overrides):
    """Validate a minimal sampled payload with some properties changed."""
    return configurations.validate_create_payload(
        {"datastreamId": 7, "minInputQuality": 2, **overrides}
    )


def event(**overrides):
    """Validate a minimal event payload with some properties changed."""
    return create(mode="event", referenceDatastreamId=8, **overrides)


def test_defaults_match_the_schema():
    values = create()
    assert values == {
        "datastreamId": 7,
        "enabled": True,
        "mode": "sampled",
        "referenceDatastreamId": None,
        "ignoreQuality": False,
        "minInputQuality": 2,
        "forceQuality": None,
        "minCoverage": None,
        "maxConsecutiveMissing": None,
        "boundaryMode": "right_closed",
        "label": "right",
        "utcOffsetMinutes": 60,
        "startTime": None,
        "endTime": None,
        "missingValues": [-999.9],
    }


@pytest.mark.parametrize("key", ["datastreamId", "minInputQuality"])
def test_required_properties(key):
    payload = {"datastreamId": 7, "minInputQuality": 2}
    del payload[key]
    with pytest.raises(BadRequest, match=f"'{key}' is required"):
        configurations.validate_create_payload(payload)


@pytest.mark.parametrize(
    "key",
    [
        "datastreamId",
        "enabled",
        "mode",
        "ignoreQuality",
        "minInputQuality",
        "boundaryMode",
        "label",
        "utcOffsetMinutes",
        "missingValues",
    ],
)
def test_not_null_properties(key):
    with pytest.raises(BadRequest, match="cannot be null"):
        create(**{key: None})


@pytest.mark.parametrize(
    "key",
    [
        "id",
        "initialized",
        "minObservations",
        "conversionFactor",
        "recomputeWindow",
        "resultQualityKey",
        "referenceMaxAge",
        "createdAt",
    ],
)
def test_read_only_and_removed_properties_are_refused(key):
    with pytest.raises(BadRequest, match="Invalid or read-only"):
        create(**{key: 1})


def test_payload_must_be_an_object():
    with pytest.raises(BadRequest):
        configurations.validate_create_payload([])


@pytest.mark.parametrize("quality", [-1, 4, True, 1.0, "3", [], {}])
def test_min_input_quality_is_a_level(quality):
    with pytest.raises(BadRequest):
        create(minInputQuality=quality)


def test_min_input_quality_zero_is_valid():
    assert create(minInputQuality=0)["minInputQuality"] == 0


@pytest.mark.parametrize("identifier", [0, -1, True, "7", 1.5, 2**63])
def test_datastream_id_is_a_positive_bigint(identifier):
    with pytest.raises(BadRequest):
        create(datastreamId=identifier)


@pytest.mark.parametrize("key", ["enabled", "ignoreQuality"])
@pytest.mark.parametrize("value", [0, 1, "true", [], {}])
def test_booleans(key, value):
    with pytest.raises(BadRequest, match="boolean"):
        create(**{key: value})


@pytest.mark.parametrize(
    "key, value",
    [
        ("mode", "continuous"),
        ("boundaryMode", "closed"),
        ("label", "mid"),
        ("label", 1),
    ],
)
def test_choices(key, value):
    with pytest.raises(BadRequest, match="must be one of"):
        create(**{key: value})


@pytest.mark.parametrize(
    "coverage", [0, -0.1, 1.01, True, "0.8", float("nan"), float("inf")]
)
def test_min_coverage_is_in_zero_one(coverage):
    with pytest.raises(BadRequest):
        create(minCoverage=coverage)


def test_min_coverage_valid_values():
    assert create(minCoverage=1)["minCoverage"] == 1.0
    assert create(minCoverage=0.8)["minCoverage"] == 0.8


@pytest.mark.parametrize("value", [-1, 1.5, True, "2", 2**31])
def test_max_consecutive_missing(value):
    with pytest.raises(BadRequest):
        create(maxConsecutiveMissing=value)


@pytest.mark.parametrize("value", [-841, 841, 60.0, True, "60"])
def test_utc_offset(value):
    with pytest.raises(BadRequest):
        create(utcOffsetMinutes=value)


@pytest.mark.parametrize("value", [-1, 1.5, True, "3", 2**63])
def test_force_quality_is_a_non_negative_bigint(value):
    with pytest.raises(BadRequest):
        create(forceQuality=value)


def test_force_quality_zero_is_valid():
    assert create(forceQuality=0)["forceQuality"] == 0


def test_event_needs_a_different_reference():
    with pytest.raises(BadRequest, match="requires 'referenceDatastreamId'"):
        create(mode="event")
    with pytest.raises(BadRequest, match="must differ"):
        create(mode="event", referenceDatastreamId=7)
    assert event()["referenceDatastreamId"] == 8


def test_reference_only_for_event():
    with pytest.raises(BadRequest, match="only for mode='event'"):
        create(referenceDatastreamId=8)


@pytest.mark.parametrize(
    "key, value", [("minCoverage", 0.8), ("maxConsecutiveMissing", 2)]
)
def test_event_without_completeness_checks(key, value):
    with pytest.raises(BadRequest, match="only for mode='sampled'"):
        event(**{key: value})


def test_times_need_a_timezone_and_an_order():
    values = create(
        startTime="2026-01-01T00:00:00+01:00", endTime="2027-01-01T00:00:00Z"
    )
    assert values["startTime"] == datetime(2025, 12, 31, 23, tzinfo=UTC)
    with pytest.raises(BadRequest, match="timezone"):
        create(startTime="2026-01-01T00:00:00")
    with pytest.raises(BadRequest, match="timezone"):
        create(endTime=1)
    with pytest.raises(BadRequest, match="before"):
        create(
            startTime="2026-01-01T00:00:00Z", endTime="2026-01-01T00:00:00Z"
        )


@pytest.mark.parametrize("field", ["startTime", "endTime"])
@pytest.mark.parametrize(
    "value",
    ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"],
)
def test_time_outside_utc_range_is_bad_request(monkeypatch, field, value):
    """An unrepresentable UTC conversion is a client error before DB access."""
    monkeypatch.setitem(api.v1.dependency_overrides, get_pool, lambda: None)
    response = TestClient(api.v1, raise_server_exceptions=False).post(
        "/Aggregations",
        json={"datastreamId": 7, "minInputQuality": 2, field: value},
    )
    assert response.status_code == 400
    assert field in response.json()["message"]


@pytest.mark.parametrize("field", ["startTime", "endTime"])
@pytest.mark.parametrize(
    "value, expected",
    [
        ("0001-01-01T00:00:00Z", datetime.min.replace(tzinfo=UTC)),
        (
            "9999-12-31T23:59:59.999999Z",
            datetime.max.replace(tzinfo=UTC),
        ),
        ("0001-01-01T01:00:00+01:00", datetime.min.replace(tzinfo=UTC)),
        (
            "9999-12-31T22:59:59.999999-01:00",
            datetime.max.replace(tzinfo=UTC),
        ),
    ],
)
def test_representable_utc_time_boundaries(field, value, expected):
    """Both UTC limits remain valid, including equivalent offset inputs."""
    assert create(**{field: value})[field] == expected


def test_missing_values():
    assert create(missingValues=[])["missingValues"] == []
    assert create(missingValues=[-999.9, -9999])["missingValues"] == [
        -999.9,
        -9999.0,
    ]
    for value in ([None], ["x"], [float("nan")], -999.9, [True]):
        with pytest.raises(BadRequest):
            create(missingValues=value)


def test_patch_accepts_only_enabled():
    assert configurations.validate_patch_payload({"enabled": False}) is False
    with pytest.raises(BadRequest, match="delete it and create it again"):
        configurations.validate_patch_payload(
            {"enabled": True, "minCoverage": 0.5}
        )
    with pytest.raises(BadRequest, match="must contain 'enabled'"):
        configurations.validate_patch_payload({})
    with pytest.raises(BadRequest, match="boolean"):
        configurations.validate_patch_payload({"enabled": None})
    with pytest.raises(BadRequest):
        configurations.validate_patch_payload([])


@pytest.mark.parametrize(
    "value, step",
    [
        ("PT10M", timedelta(minutes=10)),
        ("PT1M", timedelta(minutes=1)),
        (" P1D ", timedelta(days=1)),
        ("PT0.5S", timedelta(seconds=0.5)),
    ],
)
def test_sampling_frequency_valid(value, step):
    assert configurations.parse_sampling_frequency(value) == step


@pytest.mark.parametrize(
    "value",
    [None, 10, "", "P", "PT", "P1M", "P1Y", "PT0M", "10 minutes", "P1DT"],
)
def test_sampling_frequency_invalid(value):
    assert configurations.parse_sampling_frequency(value) is None


def test_constraint_count():
    assert configurations.constraint_count(None) == 0
    assert configurations.constraint_count({}) == 0
    assert configurations.constraint_count({"constraints": [{}, {}]}) == 2
    assert (
        configurations.constraint_count({"constraints": "[{}, {}, {}]"}) == 3
    )
    with pytest.raises(BadRequest):
        configurations.constraint_count({"constraints": "not json"})
    with pytest.raises(BadRequest):
        configurations.constraint_count({"constraints": {"a": 1}})


@pytest.mark.parametrize("role", [None, "viewer", "editor", "obs_manager"])
def test_non_administrators_cannot_manage_configurations(monkeypatch, role):
    monkeypatch.setattr(configurations, "AUTHORIZATION", 1)
    with pytest.raises(Forbidden):
        configurations.require_administrator(
            None if role is None else {"role": role}
        )
    configurations.require_administrator({"role": "administrator"})


def test_routes():
    from app.v1.api import v1

    paths = v1.openapi()["paths"]
    assert set(paths["/Aggregations"]) == {"get", "post"}
    assert set(paths["/Aggregations({aggregation_id})"]) == {
        "get",
        "patch",
        "delete",
    }
    assert not any(
        "ProcessingState" in path or "AggregationJobs" in path
        for path in paths
    )

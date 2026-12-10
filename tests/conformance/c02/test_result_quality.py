"""
test_result_quality.py -- Observation resultQuality accepts any JSON value.

Standard:  OGC 18-088 §8.2.7 (Observation.resultQuality, DQ_Element, 0..*)
Req namespace: req/create-update-delete/

resultQuality (and parameters) are stored as JSONB. A JSON number, boolean,
array or object must round-trip; a string keeps its istSOS meaning: it is the
JSON text itself ("255" is stored as the number 255).
"""

from __future__ import annotations

import pytest
from c02.conftest import create_datastream_tree

pytestmark = pytest.mark.c02

QUALITIES = [255, 0, 0.5, True, [1, 2], {"code": 3}]


@pytest.fixture
def datastream(client, unique_name, cleanup):
    return create_datastream_tree(client, unique_name, cleanup)["ds_id"]


def post_observation(client, ds_id, day, **fields):
    return client.post(
        "Observations",
        json={
            "result": 1.0,
            "phenomenonTime": f"2095-01-{day:02d}T00:00:00Z",
            "Datastream": {"@iot.id": ds_id},
            **fields,
        },
    )


def stored(client, resp, field="resultQuality"):
    return client.nav(client.location_of(resp))[field]


@pytest.mark.c02
@pytest.mark.parametrize("quality", QUALITIES, ids=repr)
def test_create_result_quality_json_value(client, datastream, quality):
    """POST /Observations with a non-string resultQuality -> 201, round-trips."""
    resp = post_observation(client, datastream, 1, resultQuality=quality)
    assert (
        resp.status_code == 201
    ), f"resultQuality={quality!r} must return 201, got {resp.status_code}: {resp.text[:300]}"
    assert stored(client, resp) == quality


@pytest.mark.c02
def test_create_result_quality_string_is_json_text(client, datastream):
    """Backward compatible: the string "255" is stored as the number 255."""
    resp = post_observation(client, datastream, 2, resultQuality="255")
    assert resp.status_code == 201, resp.text[:300]
    assert stored(client, resp) == 255


@pytest.mark.c02
def test_patch_result_quality_number(client, datastream):
    """PATCH /Observations(id) with a numeric resultQuality -> 200, stored."""
    resp = post_observation(client, datastream, 3)
    assert resp.status_code == 201, resp.text[:300]
    url = client.location_of(resp)
    patch = client.patch(url, json={"resultQuality": 7})
    assert (
        patch.status_code == 200
    ), f"PATCH resultQuality=7 must return 200, got {patch.status_code}: {patch.text[:300]}"
    assert client.nav(url)["resultQuality"] == 7

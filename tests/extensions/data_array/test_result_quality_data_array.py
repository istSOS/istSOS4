"""
test_result_quality_data_array.py -- resultQuality JSON values in the Data
Array create endpoints (/CreateObservations, /BulkObservations).

resultQuality is stored as JSONB: a number must be accepted like a JSON value,
and a string keeps its istSOS meaning (the JSON text itself, "100" -> 100).
Rows go to the seed DS1 in 2095 and are removed with a Filtered Delete.
"""

from __future__ import annotations

import pytest
from client import format_id

pytestmark = pytest.mark.data_array

WINDOW = "phenomenonTime ge 2095-01-01T00:00:00Z and phenomenonTime lt 2096-01-01T00:00:00Z"


@pytest.fixture
def ds_id(client, seed):
    flt = f"Datastream/id eq {format_id(seed.ds1.id)} and {WINDOW}"
    client.delete("Observations", params={"$filter": flt})
    yield seed.ds1.id
    client.delete("Observations", params={"$filter": flt})


def qualities(client, ds_id):
    values = client.get(
        f"Datastreams({format_id(ds_id)})/Observations",
        params={
            "$filter": WINDOW,
            "$orderby": "phenomenonTime asc",
            "$select": "resultQuality",
        },
    ).json()["value"]
    return [v["resultQuality"] for v in values]


def payload(ds_id):
    return [
        {
            "Datastream": {"@iot.id": ds_id},
            "components": ["result", "phenomenonTime", "resultQuality"],
            "dataArray": [
                [1.0, "2095-01-04T00:00:00Z", 255],
                [2.0, "2095-01-05T00:00:00Z", "100"],
            ],
        }
    ]


def test_create_observations_result_quality_number(client, ds_id):
    """POST /CreateObservations with a numeric resultQuality: every row is
    created (no "error" entries)."""
    resp = client.post("CreateObservations", json=payload(ds_id))
    assert resp.status_code == 201, resp.text[:300]
    assert "error" not in resp.json(), f"rows failed: {resp.json()}"
    assert qualities(client, ds_id) == [255, 100]


def test_bulk_observations_result_quality_number(client, ds_id):
    """POST /BulkObservations with a numeric resultQuality -> 201."""
    resp = client.post("BulkObservations", json=payload(ds_id))
    assert (
        resp.status_code == 201
    ), f"BulkObservations must return 201, got {resp.status_code}: {resp.text[:300]}"
    assert qualities(client, ds_id) == [255, 100]

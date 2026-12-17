"""
test_bulk_observations.py -- POST /BulkObservations (istSOS4 bulk create).

/BulkObservations takes the same Data Array payload as /CreateObservations but
inserts each set in one statement. A statement takes at most 32767 bind
parameters, so the rows must not cost one parameter per value: a set with more
than ~3300 rows used to fail with 500.

Every test writes to the seed DS1 in a far-future window (2097) and removes it
with a Filtered Delete, so DS1 keeps its 2 seed Observations.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from client import format_id

pytestmark = pytest.mark.data_array

START = datetime(2097, 1, 1, tzinfo=timezone.utc)
WINDOW = "phenomenonTime ge 2097-01-01T00:00:00Z and phenomenonTime lt 2098-01-01T00:00:00Z"


def rows(n, with_result_time=True):
    out = []
    for i in range(n):
        t = (START + timedelta(minutes=10 * i)).isoformat().replace("+00:00", "Z")
        out.append([i * 0.5, t, t] if with_result_time else [i * 0.5, t])
    return out


def window_filter(ds_id):
    return f"Datastream/id eq {format_id(ds_id)} and {WINDOW}"


def count_window(client, ds_id):
    r = client.get(
        "Observations",
        params={"$filter": window_filter(ds_id), "$count": "true", "$top": "0"},
    )
    assert r.status_code == 200, r.text[:300]
    return r.json()["@iot.count"]


@pytest.fixture
def clean_window(client, seed):
    """Delete DS1's Observations in the test window before and after."""
    ds_id = seed.ds1.id
    client.delete("Observations", params={"$filter": window_filter(ds_id)})
    yield ds_id
    client.delete("Observations", params={"$filter": window_filter(ds_id)})


def test_bulk_observations_many_rows(client, clean_window):
    """5000 rows in one set (over 32767 parameters at one per value) -> 201,
    all rows stored."""
    n = 5000
    payload = [
        {
            "Datastream": {"@iot.id": clean_window},
            "components": ["result", "phenomenonTime", "resultTime"],
            "dataArray": rows(n),
        }
    ]
    resp = client.post("BulkObservations", json=payload)
    assert (
        resp.status_code == 201
    ), f"BulkObservations with {n} rows must return 201, got {resp.status_code}: {resp.text[:300]}"
    assert count_window(client, clean_window) == n


def test_bulk_observations_rows_without_result_time(client, clean_window):
    """Optional columns stay optional: rows without resultTime are stored."""
    payload = [
        {
            "Datastream": {"@iot.id": clean_window},
            "components": ["result", "phenomenonTime"],
            "dataArray": rows(3, with_result_time=False),
        }
    ]
    resp = client.post("BulkObservations", json=payload)
    assert resp.status_code == 201, resp.text[:300]
    assert count_window(client, clean_window) == 3


def test_bulk_observations_empty_data_array(client, clean_window):
    """An empty dataArray is a client error (400), not a server error."""
    payload = [
        {
            "Datastream": {"@iot.id": clean_window},
            "components": ["result", "phenomenonTime"],
            "dataArray": [],
        }
    ]
    resp = client.post("BulkObservations", json=payload)
    assert (
        resp.status_code == 400
    ), f"empty dataArray must return 400, got {resp.status_code}: {resp.text[:300]}"


def test_bulk_observations_row_length_mismatch(client, clean_window):
    """A row with fewer values than components -> 400, nothing stored."""
    good = rows(2, with_result_time=False)
    payload = [
        {
            "Datastream": {"@iot.id": clean_window},
            "components": ["result", "phenomenonTime"],
            "dataArray": [*good, [1.0]],
        }
    ]
    resp = client.post("BulkObservations", json=payload)
    assert (
        resp.status_code == 400
    ), f"short row must return 400, got {resp.status_code}: {resp.text[:300]}"
    assert count_window(client, clean_window) == 0

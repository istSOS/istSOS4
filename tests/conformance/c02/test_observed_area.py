"""
c02/test_observed_area.py -- Datastream.observedArea covers the
FeaturesOfInterest of its Observations.

STA 1.1 defines observedArea as the spatial bounding box of the
FeaturesOfInterest of the Datastream's Observations. These tests create
Observations through the paths that set it (auto-generated FoI from the
Thing's Location, and an explicit FoI) and check the box after a Thing moves
and after every Observation is deleted.
"""

from __future__ import annotations

import pytest
import sample_data
from c02.conftest import create_datastream_tree
from client import format_id, id_from_self_link


def point(x, y):
    return {"type": "Point", "coordinates": [x, y]}


def positions(coords):
    """Every [x, y] position in GeoJSON coordinates of any nesting depth."""
    if not isinstance(coords[0], list):
        return [coords]
    return [p for part in coords for p in positions(part)]


def covers(geometry, x, y):
    """Whether the bounding box of a GeoJSON geometry contains (x, y)."""
    points = positions(geometry["coordinates"])
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    return min(xs) <= x <= max(xs) and min(ys) <= y <= max(ys)


def observed_area(client, ds_id):
    return client.by_id("Datastreams", ds_id).get("observedArea")


def post_observation(client, ds_id, minute, foi_id=None):
    payload = sample_data.minimal_observation(
        "area", ds_id, phenomenon_time=f"2015-03-04T00:{minute:02d}:00Z"
    )
    payload.pop("FeatureOfInterest", None)
    if foi_id is not None:
        payload["FeatureOfInterest"] = {"@iot.id": foi_id}
    resp = client.create("Observations", payload)
    assert resp.status_code == 201, resp.text[:300]
    return client.location_of(resp)


def create_location(client, unique_name, cleanup, x, y):
    payload = sample_data.minimal_location(unique_name("area-loc"))
    payload["location"] = point(x, y)
    resp = client.create("Locations", payload)
    assert resp.status_code == 201, resp.text[:300]
    url = client.location_of(resp)
    cleanup(url)
    return id_from_self_link(url)


def foi_of(client, observation_url):
    return client.nav(f"{observation_url}/FeatureOfInterest")["feature"]


@pytest.mark.c02
def test_observed_area_follows_thing_to_a_location_with_existing_foi(
    client, unique_name, cleanup
):
    """A Thing moves to a Location whose FoI another Thing generated."""
    shared = create_location(client, unique_name, cleanup, 7.5, 45.5)

    # Thing 1 at the shared Location: its first Observation generates the FoI.
    first = create_datastream_tree(client, unique_name, cleanup)
    resp = client.patch(
        f"Things({format_id(first['thing_id'])})",
        json={"Locations": [{"@iot.id": shared}]},
    )
    assert resp.status_code == 200, resp.text[:300]
    generated = post_observation(client, first["ds_id"], 0)
    assert foi_of(client, generated) == point(7.5, 45.5)

    # Thing 2 starts elsewhere, then moves to the shared Location.
    second = create_datastream_tree(client, unique_name, cleanup)
    post_observation(client, second["ds_id"], 0)
    resp = client.patch(
        f"Things({format_id(second['thing_id'])})",
        json={"Locations": [{"@iot.id": shared}]},
    )
    assert resp.status_code == 200, resp.text[:300]
    moved = post_observation(client, second["ds_id"], 1)
    assert foi_of(client, moved) == point(7.5, 45.5)

    area = observed_area(client, second["ds_id"])
    assert area is not None and covers(area, 7.5, 45.5), area


@pytest.mark.c02
@pytest.mark.parametrize("foi", ["explicit", "generated"])
def test_observed_area_is_rebuilt_after_all_observations_are_deleted(
    client, unique_name, cleanup, foi
):
    """Deleting every Observation clears observedArea; the next sets it."""
    tree = create_datastream_tree(client, unique_name, cleanup)
    ds_id = tree["ds_id"]
    foi_id = None
    if foi == "explicit":
        tag = unique_name("area-foi")
        payload = sample_data.minimal_feature_of_interest(tag)
        payload["feature"] = point(6.5, 46.5)
        resp = client.create("FeaturesOfInterest", payload)
        assert resp.status_code == 201, resp.text[:300]
        foi_url = client.location_of(resp)
        cleanup(foi_url)
        foi_id = id_from_self_link(foi_url)

    first = post_observation(client, ds_id, 0, foi_id)
    expected = foi_of(client, first)["coordinates"]
    assert covers(observed_area(client, ds_id), *expected)

    assert client.delete(first).status_code == 200
    assert observed_area(client, ds_id) is None

    post_observation(client, ds_id, 1, foi_id)
    area = observed_area(client, ds_id)
    assert area is not None and covers(area, *expected), area

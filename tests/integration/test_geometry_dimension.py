"""Run against a disposable server with the same GEOMETRY_DIMENSION setting."""

import os
import uuid

import httpx
import pytest

BASE_URL = os.getenv("STA_BASE_URL")
DIMENSION = os.getenv("GEOMETRY_DIMENSION")
pytestmark = pytest.mark.skipif(
    not BASE_URL or DIMENSION not in ("2", "3"),
    reason="Set STA_BASE_URL and GEOMETRY_DIMENSION for a disposable test server",
)


@pytest.mark.parametrize(
    "entity, field", [("Locations", "location"), ("FeaturesOfInterest", "feature")]
)
def test_geometry_writes(entity, field):
    valid = [8, 46, 100][: int(DIMENSION)]
    invalid = [8, 46] if DIMENSION == "3" else [8, 46, 100]
    payload = {
        "name": f"dimension-{uuid.uuid4().hex}",
        "description": "Sensor site",
        "encodingType": "application/geo+json",
        field: {"type": "Point", "coordinates": valid},
    }
    wrong = {field: {"type": "Point", "coordinates": invalid}}
    with httpx.Client(base_url=BASE_URL.rstrip("/") + "/") as client:
        response = client.post(entity, json={**payload, **wrong})
        assert response.status_code == 400
        assert f"{DIMENSION}D" in response.text
        created = client.post(entity, json=payload)
        assert created.status_code == 201
        url = created.headers["location"]
        try:
            assert client.get(url).json()[field]["coordinates"] == valid
            for method in ("PATCH", "PUT"):
                body = wrong if method == "PATCH" else {**payload, **wrong}
                assert client.request(method, url, json=body).status_code == 400
                assert client.get(url).json()[field]["coordinates"] == valid
                valid[0] += 1
                assert client.request(method, url, json=payload).status_code == 200
                assert client.get(url).json()[field]["coordinates"] == valid
        finally:
            client.delete(url).raise_for_status()

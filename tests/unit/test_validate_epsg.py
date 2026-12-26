import pytest
from app.utils import utils


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"crs": None},
    ],
)
def test_validate_epsg_allows_missing_or_none_crs(payload):
    utils.validate_epsg(payload)


@pytest.mark.parametrize(
    "crs_name",
    [
        "EPSG:4326",
        "epsg:4326",
        "urn:ogc:def:crs:EPSG::4326",
        "urn:ogc:def:crs:EPSG:6.3:4326",
        " EPSG:4326 ",
    ],
)
def test_validate_epsg_accepts_valid_formats(monkeypatch, crs_name):
    monkeypatch.setattr(utils, "EPSG", 4326)
    utils.validate_epsg({"crs": {"type": "name", "properties": {"name": crs_name}}})


@pytest.mark.parametrize(
    "crs_name",
    [
        "EPSG:3857",
        "urn:ogc:def:crs:EPSG::3857",
    ],
)
def test_validate_epsg_rejects_mismatched_code(monkeypatch, crs_name):
    monkeypatch.setattr(utils, "EPSG", 4326)
    with pytest.raises(
        ValueError, match="Invalid EPSG code. Expected 4326, got 3857"
    ):
        utils.validate_epsg(
            {"crs": {"type": "name", "properties": {"name": crs_name}}}
        )


@pytest.mark.parametrize(
    "crs",
    [
        "EPSG:4326",
        {},
        {"properties": "bad"},
        {"properties": {}},
        {"properties": {"name": 4326}},
        {"properties": {"name": ""}},
        {"properties": {"name": "EPSG4326"}},
        {"properties": {"name": "EPSG:abc"}},
    ],
)
def test_validate_epsg_rejects_malformed_crs_with_value_error(monkeypatch, crs):
    monkeypatch.setattr(utils, "EPSG", 4326)
    with pytest.raises(ValueError):
        utils.validate_epsg({"crs": crs})

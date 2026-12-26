import pytest

from app import parse_geometry_dimension
from app.utils.utils import validate_geometry_dimension


@pytest.mark.parametrize(
    "value, expected", [(None, None), ("", None), ("2", 2), ("3", 3)]
)
def test_dimension_setting(value, expected):
    assert parse_geometry_dimension(value) == expected


@pytest.mark.parametrize("value", ["0", "4", "2D", "xyz"])
def test_invalid_setting(value):
    with pytest.raises(ValueError, match="GEOMETRY_DIMENSION"):
        parse_geometry_dimension(value)


@pytest.mark.parametrize("dimension", [2, 3])
@pytest.mark.parametrize(
    "kind, depth",
    [
        ("Point", 0),
        ("MultiPoint", 1),
        ("LineString", 1),
        ("MultiLineString", 2),
        ("Polygon", 2),
        ("MultiPolygon", 3),
    ],
)
def test_every_position_is_checked(kind, depth, dimension):
    position = [8, 46, 100][:dimension]
    coordinates = position
    for _ in range(depth):
        coordinates = [coordinates]
    geometry = {"type": kind, "coordinates": coordinates}
    validate_geometry_dimension(geometry, dimension)
    position.append(10)
    with pytest.raises(ValueError, match=f"{dimension}D"):
        validate_geometry_dimension(geometry, dimension)


def test_nested_mixed_dimensions():
    line = {"type": "LineString", "coordinates": [[8, 46], [9, 47, 100]]}
    collection = {"type": "GeometryCollection", "geometries": [line]}
    with pytest.raises(ValueError, match="2D"):
        validate_geometry_dimension(collection, 2)
    with pytest.raises(ValueError, match="3D"):
        validate_geometry_dimension(collection, 3)


@pytest.mark.parametrize("coordinates", [None, [], ["bad", 46], [True, 46], [[8, 46]]])
def test_invalid_position(coordinates):
    with pytest.raises(ValueError):
        validate_geometry_dimension({"type": "Point", "coordinates": coordinates}, 2)

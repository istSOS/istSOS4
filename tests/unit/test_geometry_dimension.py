# Copyright 2025 SUPSI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest
from unittest.mock import patch

from app.utils.utils import validate_geometry_dimension

POINT_2D = {"type": "Point", "coordinates": [8.95, 46.0]}
POINT_3D = {"type": "Point", "coordinates": [8.95, 46.0, 273.0]}
POLYGON_3D = {
    "type": "Polygon",
    "coordinates": [
        [[0, 0, 1], [1, 0, 1], [1, 1, 1], [0, 0, 1]],
    ],
}
MIXED_LINE = {
    "type": "LineString",
    "coordinates": [[0, 0, 1], [1, 1]],
}


class GeometryDimensionTest(unittest.TestCase):
    def test_not_enforced_by_default(self):
        with patch("app.utils.utils.GEOMETRY_DIMENSION", 0):
            validate_geometry_dimension(POINT_2D)
            validate_geometry_dimension(POINT_3D)
            validate_geometry_dimension(MIXED_LINE)

    def test_2d_accepts_2d_and_rejects_3d(self):
        with patch("app.utils.utils.GEOMETRY_DIMENSION", 2):
            validate_geometry_dimension(POINT_2D)
            with self.assertRaisesRegex(ValueError, "Expected 2D.*got 3D"):
                validate_geometry_dimension(POINT_3D)

    def test_3d_accepts_3d_and_rejects_2d(self):
        with patch("app.utils.utils.GEOMETRY_DIMENSION", 3):
            validate_geometry_dimension(POINT_3D)
            validate_geometry_dimension(POLYGON_3D)
            with self.assertRaisesRegex(ValueError, "Expected 3D.*got 2D"):
                validate_geometry_dimension(POINT_2D)

    def test_mixed_coordinates_are_rejected(self):
        with patch("app.utils.utils.GEOMETRY_DIMENSION", 3):
            with self.assertRaises(ValueError):
                validate_geometry_dimension(MIXED_LINE)

    def test_feature_and_geometry_collection(self):
        feature = {"type": "Feature", "geometry": POINT_2D, "properties": {}}
        collection = {
            "type": "GeometryCollection",
            "geometries": [POINT_3D, POINT_2D],
        }
        with patch("app.utils.utils.GEOMETRY_DIMENSION", 3):
            with self.assertRaises(ValueError):
                validate_geometry_dimension(feature)
            with self.assertRaises(ValueError):
                validate_geometry_dimension(collection)


if __name__ == "__main__":
    unittest.main()

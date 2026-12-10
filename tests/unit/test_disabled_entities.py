# Copyright 2026 SUPSI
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

from app.sta2rest.odata_query.exceptions import InvalidCollectionException
from app.sta2rest.sta2rest import STA2REST, VERSION

MODULE = "app.sta2rest.sta2rest"


def uri(path):
    return f"/istsos4{VERSION}/{path}"


class DisabledCommitTest(unittest.TestCase):
    def flags(self, versioning=False, authorization=False):
        return (
            patch(f"{MODULE}.VERSIONING", versioning),
            patch(f"{MODULE}.AUTHORIZATION", authorization),
        )

    def test_disabled_commit_is_unknown(self):
        v, a = self.flags()
        with v, a:
            for path in ("Commits", "Commits(1)", "Things(1)/Commit"):
                with self.subTest(path=path):
                    with self.assertRaises(InvalidCollectionException):
                        STA2REST.parse_uri(uri(path))

    def test_enabled_commit_still_parses(self):
        for v, a in (
            self.flags(versioning=True),
            self.flags(authorization=True),
        ):
            with self.subTest(), v, a:
                self.assertEqual(
                    ("Commit", None),
                    STA2REST.parse_uri(uri("Commits"))["entity"],
                )

    def test_other_entities_unaffected(self):
        v, a = self.flags()
        with v, a:
            result = STA2REST.parse_uri(uri("Things(1)/Datastreams"))
            self.assertEqual(("Datastream", None), result["entity"])


if __name__ == "__main__":
    unittest.main()

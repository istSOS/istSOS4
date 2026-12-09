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

from app.db.sqlalchemy_db import SCHEMA_NAME, Base
from sqlalchemy.dialects.postgresql.base import TIMESTAMP
from sqlalchemy.dialects.postgresql.json import JSON
from sqlalchemy.dialects.postgresql.ranges import TSTZRANGE
from sqlalchemy.sql.schema import Column, PrimaryKeyConstraint
from sqlalchemy.sql.sqltypes import Boolean, Float, Integer, Text


class ObservationTravelTime(Base):
    __tablename__ = "Observation_traveltime"

    id = Column(Integer)
    self_link = Column("@iot.selfLink", Text)
    featuresofinterest_navigation_link = Column(
        "FeatureOfInterest@iot.navigationLink", Text
    )
    datastream_navigation_link = Column("Datastream@iot.navigationLink", Text)
    commit_navigation_link = Column("Commit@iot.navigationLink", Text)
    observationgroup_navigation_link = Column(
        "ObservationGroups@iot.navigationLink", Text
    )
    objects_navigation_link = Column("Objects@iot.navigationLink", Text)
    subjects_navigation_link = Column("Subjects@iot.navigationLink", Text)
    phenomenon_time_start = Column("phenomenonTimeStart", TIMESTAMP)
    phenomenon_time_end = Column("phenomenonTimeEnd", TIMESTAMP)
    result_time = Column("resultTime", TIMESTAMP, nullable=False)
    result = Column(JSON, nullable=True)
    result_string = Column("resultString", Text)
    result_number = Column("resultNumber", Float)
    result_boolean = Column("resultBoolean", Boolean)
    result_json = Column("resultJSON", JSON)
    result_quality = Column("resultQuality", JSON)
    valid_time = Column("validTime", TSTZRANGE)
    parameters = Column(JSON)
    datastream_id = Column(Integer)
    featuresofinterest_id = Column(Integer)
    commit_id = Column(Integer)

    featuresofinterest = Column("FeaturesOfInterest")
    datastream = Column("Datastream")
    commit = Column("Commit")
    observationgroup = Column("ObservationGroup")
    objects = Column("Objects")
    subjects = Column("Subjects")
    system_time_validity = Column("systemTimeValidity", TSTZRANGE)

    __table_args__ = (
        PrimaryKeyConstraint(id, system_time_validity),
        {"schema": SCHEMA_NAME},
    )

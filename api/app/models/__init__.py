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

from .campaign import Campaign
from .campaign_traveltime import CampaignTravelTime
from .commit import Commit
from .datastream import Datastream
from .datastream_traveltime import DatastreamTravelTime
from .feature_of_interest import FeaturesOfInterest
from .feature_of_interest_traveltime import FeaturesOfInterestTravelTime
from .historical_location import HistoricalLocation
from .historical_location_traveltime import HistoricalLocationTravelTime
from .license import License
from .license_traveltime import LicenseTravelTime
from .location import Location
from .location_traveltime import LocationTravelTime
from .network import Network
from .network_traveltime import NetworkTravelTime
from .observation import Observation
from .observation_group import ObservationGroup
from .observation_group_traveltime import ObservationGroupTravelTime
from .observation_traveltime import ObservationTravelTime
from .observed_property import ObservedProperty
from .observed_property_traveltime import ObservedPropertyTravelTime
from .party import Party
from .party_traveltime import PartyTravelTime
from .relation import Relation
from .relation_traveltime import RelationTravelTime
from .sensor import Sensor
from .sensor_traveltime import SensorTravelTime
from .thing import Thing
from .thing_traveltime import ThingTravelTime

__all__ = [
    "Network",
    "Commit",
    "Location",
    "Thing",
    "HistoricalLocation",
    "ObservedProperty",
    "Sensor",
    "Datastream",
    "FeaturesOfInterest",
    "Observation",
    "Party",
    "License",
    "Campaign",
    "ObservationGroup",
    "Relation",
    "NetworkTravelTime",
    "LocationTravelTime",
    "ThingTravelTime",
    "HistoricalLocationTravelTime",
    "ObservedPropertyTravelTime",
    "SensorTravelTime",
    "DatastreamTravelTime",
    "FeaturesOfInterestTravelTime",
    "ObservationTravelTime",
    "PartyTravelTime",
    "LicenseTravelTime",
    "CampaignTravelTime",
    "ObservationGroupTravelTime",
    "RelationTravelTime",
]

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

"""Environment settings.

Reads the environment variables shared by the commands and the service, and
creates the istSOS4 API client.

    AGGREGATION_API_URL         istSOS4 API root including the version,
                                e.g. http://localhost:8018/istsos4/v1.1 (http://api:5000/... in Docker)
    AGGREGATION_API_USERNAME    istSOS4 user, when authorization is enabled
    AGGREGATION_API_PASSWORD    required when logging in
    AGGREGATION_API_AUTH        log in to the API (default: true when a username is set)
    AGGREGATION_PAGE_SIZE       observations per API request (default 1000)
    AGGREGATION_DB_DSN          e.g. host=localhost port=45432 dbname=istsos user=postgres password=***
                                (the password can also come from PGPASSWORD, read by libpq)
    VERSIONING                  1 when istSOS4 has versioning (same variable as the API, default 0)
    AGGREGATION_LOOKBACK        without versioning: phenomenonTime window read again at
                                every cycle, ISO 8601 duration (default PT6H)
    AGGREGATION_DAILY_LOOKBACK  without versioning: window of the first cycle of each
                                day (default P7D)
"""

import os
import sys
from datetime import timedelta

from istsos4_client import Client
from service.calculation import parse_sampling_frequency
from service.cycle import ChangeDetection

TRUE_WORDS = ("1", "true", "yes", "on")
FALSE_WORDS = ("0", "false", "no", "off", "")


def env_value(
    name: str, required: bool = True, default: str | None = None
) -> str | None:
    """Environment variable; exits with a message if a required one is missing."""
    value = os.environ.get(name, default)
    if required and not value:
        sys.exit(f"Missing environment variable {name}")
    return value


def env_flag(name: str, default: bool = False) -> bool:
    """Boolean environment variable (1/true/yes/on or 0/false/no/off)."""
    value = os.environ.get(name)
    if value is None:
        return default
    text = value.strip().lower()
    if text in TRUE_WORDS:
        return True
    if text in FALSE_WORDS:
        return False
    sys.exit(
        f"Environment variable {name} must be true or false, not {value!r}"
    )


def env_int(name: str, default: int) -> int:
    """Integer environment variable."""
    value = os.environ.get(name)
    if value is None or not value.strip():
        return default
    try:
        return int(value)
    except ValueError:
        sys.exit(
            f"Environment variable {name} must be an integer, not {value!r}"
        )


def database_dsn() -> str:
    """Database connection string."""
    return env_value("AGGREGATION_DB_DSN")


def page_size() -> int:
    """Observations per API request."""
    return env_int("AGGREGATION_PAGE_SIZE", 1000)


def env_duration(name: str, default: str) -> timedelta:
    """Fixed ISO 8601 duration environment variable (e.g. PT6H, P7D)."""
    value = os.environ.get(name)
    if value is None or not value.strip():
        value = default
    try:
        return parse_sampling_frequency(value)
    except ValueError:
        sys.exit(
            f"Environment variable {name} must be a fixed ISO 8601 duration, "
            f"not {value!r}"
        )


def change_detection() -> ChangeDetection:
    """How changed observations are found: VERSIONING and the windows."""
    try:
        return ChangeDetection(
            versioning=env_flag("VERSIONING"),
            lookback=env_duration("AGGREGATION_LOOKBACK", "PT6H"),
            daily_lookback=env_duration("AGGREGATION_DAILY_LOOKBACK", "P7D"),
        )
    except ValueError as error:
        sys.exit(f"Invalid change detection settings: {error}")


def describe_changes(changes: ChangeDetection) -> str:
    """One line for the log: how changed observations are found."""
    if changes.versioning:
        return "versioning: changes read through systemTimeValidity"
    return (
        "no versioning: phenomenonTime read again over the last "
        f"{changes.lookback} at every cycle and {changes.daily_lookback} "
        "at the first cycle of each day"
    )


def make_client() -> Client:
    """istSOS4 API client; logs in when AGGREGATION_API_AUTH is true."""
    username = env_value("AGGREGATION_API_USERNAME", required=False)
    if not env_flag("AGGREGATION_API_AUTH", default=bool(username)):
        return Client(env_value("AGGREGATION_API_URL"))
    return Client(
        env_value("AGGREGATION_API_URL"),
        username=env_value("AGGREGATION_API_USERNAME"),
        password=env_value("AGGREGATION_API_PASSWORD"),
    )

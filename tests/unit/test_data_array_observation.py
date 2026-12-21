import asyncio
import json
from datetime import datetime, timezone

import app.v1.endpoints.create.data_array_observation as data_array


class Transaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        return False


class Connection:
    def transaction(self):
        return Transaction()

    async def fetch(self, query, *args):
        assert query.lstrip().startswith(
            'INSERT INTO sensorthings."Observation"'
        )
        timestamp = datetime(2099, 6, 1, tzinfo=timezone.utc)
        return [
            {
                "id": 42,
                "phenomenonTimeStart": timestamp,
                "phenomenonTimeEnd": timestamp,
                "resultTime": None,
                "datastream_id": 7,
                "featuresofinterest_id": 11,
            }
        ]


class Acquisition:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, exc_type, exc_value, traceback):
        return False


class Pool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return Acquisition(self.connection)


def test_create_data_array_generates_feature_of_interest_once(monkeypatch):
    generation_calls = []

    async def generate_feature_of_interest(
        payload, connection, commit_id=None
    ):
        generation_calls.append(payload)
        payload["featuresofinterest_id"] = 11

    async def get_observation_type(connection, datastream_id):
        return None

    async def set_commit(connection, commit_message, current_user):
        return None

    async def no_op(*args, **kwargs):
        return None

    def no_op_sync(*args, **kwargs):
        return None

    monkeypatch.setattr(
        data_array,
        "generate_feature_of_interest",
        generate_feature_of_interest,
    )
    monkeypatch.setattr(
        data_array, "get_observation_type", get_observation_type
    )
    monkeypatch.setattr(data_array, "set_commit", set_commit)
    monkeypatch.setattr(data_array, "handle_associations", no_op)
    monkeypatch.setattr(data_array, "handle_result_field", no_op_sync)
    monkeypatch.setattr(data_array, "update_datastream_time_ranges", no_op)
    monkeypatch.setattr(
        data_array,
        "build_self_link",
        lambda entity, entity_id: f"/{entity}({entity_id})",
    )

    response = asyncio.run(
        data_array.data_array_observation(
            payload=[
                {
                    "Datastream": {"@iot.id": 7},
                    "components": ["phenomenonTime", "result"],
                    "dataArray": [["2099-06-01T00:00:00Z", "1.0"]],
                }
            ],
            commit_message=None,
            current_user=None,
            pool=Pool(Connection()),
        )
    )

    assert response.status_code == 201
    assert json.loads(response.body) == ["/Observation(42)"]
    assert len(generation_calls) == 1

from datetime import datetime, timedelta, timezone

import pytest
from istsos4_client.models import Datastream
from istsos4_client.models import Observation as ApiObservation
from service.source import Source, SourceError, api_time, instant_of

CET = timezone(timedelta(hours=1))


class FakeClient:
    """Answers like istsos4-client and records the queries."""

    def __init__(self, observations=(), datastream=None):
        self.observations = list(observations)
        self.datastream = datastream
        self.calls = []

    def get(self, entity, entity_id, **options):
        assert entity is Datastream
        return self.datastream

    def iter(self, entity, **query):
        assert entity is ApiObservation
        self.calls.append(query)
        yield from sorted(
            self.observations,
            key=lambda item: instant_of(item.phenomenon_time),
            reverse=query["orderby"] == "phenomenonTime desc",
        )


def api_observation(iot_id, time, result=1.0, quality="15"):
    return ApiObservation.deserialize(
        {
            "@iot.id": iot_id,
            "phenomenonTime": time,
            "result": result,
            "resultQuality": quality,
        }
    )


def test_nodata_pair_is_missing_only_for_virtual_reads():
    stamp = "2026-11-25T10:10:00+01:00"
    source = Source(FakeClient([
        api_observation(1, stamp, -999.9, 0),
        api_observation(2, stamp, -999.9, 15),
        api_observation(3, stamp, 2, 0),
    ]))
    time = datetime.fromisoformat(stamp)
    physical = source.observations(10, time, time)
    virtual = source.observations(10, time, time, virtual=True)
    assert [row.result for row in physical] == [-999.9, -999.9, 2]
    assert [(row.result, row.result_quality) for row in virtual] == [
        (None, 0), (-999.9, 15), (2, 0)
    ]


def test_api_time_is_utc():
    assert (
        api_time(datetime(2026, 11, 25, 10, 0, tzinfo=CET))
        == "2026-11-25T09:00:00Z"
    )
    assert (
        api_time(datetime(2026, 11, 25, 10, 0, 0, 500, tzinfo=CET))
        == "2026-11-25T09:00:00.000500Z"
    )
    with pytest.raises(ValueError):
        api_time(datetime(2026, 11, 25, 10))


def test_observations_query_and_conversion():
    client = FakeClient(
        [api_observation(1, "2026-11-25T10:10:00+01:00", 2.5, "15")]
    )
    source = Source(client, page_size=500)
    result = source.observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert client.calls[0] == {
        "parent": "Datastreams(10)",
        "filter": "phenomenonTime ge 2026-11-25T09:00:00Z "
        "and phenomenonTime le 2026-11-25T10:00:00Z",
        "select": "@iot.id,phenomenonTime,result,resultQuality",
        "orderby": "phenomenonTime asc",
        "top": 500,
    }
    observation = result[0]
    assert observation.phenomenon_time == datetime(
        2026, 11, 25, 10, 10, tzinfo=CET
    )
    assert (observation.result, observation.result_quality) == (2.5, "15")


def test_virtual_observations_preserve_inherited_ids_and_interval_ties():
    client = FakeClient(
        [
            api_observation(2, "2026-11-25T10:20:00+01:00", result=5),
            api_observation(
                2, "2026-11-25T10:20:00+01:00/2026-11-25T10:30:00+01:00",
                result=None, quality=None,
            ),
        ]
    )
    result = Source(client, page_size=1).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
        virtual=True,
    )
    assert client.calls == [{
        "parent": "Datastreams(10)",
        "filter": "lower(phenomenonTime) ge 2026-11-25T09:00:00Z "
        "and lower(phenomenonTime) le 2026-11-25T10:00:00Z",
        "select": "@iot.id,phenomenonTime,result,resultQuality",
        "orderby": "phenomenonTime asc",
        "top": 1,
    }]
    assert [o.result for o in result] == [5, None]
    assert result[0].phenomenon_time == result[1].phenomenon_time
    assert result[1].result_quality is None


def test_interval_phenomenon_time_uses_its_start():
    client = FakeClient(
        [
            api_observation(
                1, "2026-11-25T10:00:00+01:00/2026-11-25T10:10:00+01:00"
            )
        ]
    )
    result = Source(client).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert result[0].phenomenon_time == datetime(2026, 11, 25, 10, tzinfo=CET)


def test_changed_observations_filter_on_system_time():
    client = FakeClient()
    Source(client).changed_observations(
        7,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 10, 10, tzinfo=CET),
    )
    assert client.calls[0]["parent"] == "Datastreams(7)"
    assert client.calls[0]["filter"] == (
        "lower(systemTimeValidity) gt 2026-11-25T09:00:00Z "
        "and lower(systemTimeValidity) le 2026-11-25T09:10:00Z"
    )


def test_first_and_last_observation_time():
    client = FakeClient(
        [
            api_observation(1, "2026-11-25T10:10:00+01:00"),
            api_observation(2, "2026-11-25T10:20:00+01:00"),
        ]
    )
    source = Source(client)
    assert source.first_observation_time(10) == datetime(
        2026, 11, 25, 10, 10, tzinfo=CET
    )
    assert source.last_observation_time(10) == datetime(
        2026, 11, 25, 10, 20, tzinfo=CET
    )
    assert client.calls[-1]["top"] == 1


@pytest.mark.parametrize("virtual", [False, True])
def test_last_observation_time_until(virtual):
    client = FakeClient()
    assert (
        Source(client).last_observation_time(
            3, until=datetime(2026, 11, 25, 12, tzinfo=CET), virtual=virtual
        )
        is None
    )
    assert client.calls[0]["parent"] == "Datastreams(3)"
    field = "lower(phenomenonTime)" if virtual else "phenomenonTime"
    assert client.calls[0]["filter"] == f"{field} le 2026-11-25T11:00:00Z"


def datastream(properties):
    return Datastream.deserialize(
        {
            "@iot.id": 10,
            "name": "t",
            "description": "t",
            "observationType": "x",
            "unitOfMeasurement": {
                "name": "C",
                "symbol": "C",
                "definition": "x",
            },
            "properties": properties,
        }
    )


def test_datastream_info():
    client = FakeClient(
        datastream=datastream(
            {
                "samplingFrequency": "PT10M",
                "constraints": [{"type": "flagRange"}, {"type": "flagZScore"}],
            }
        )
    )
    info = Source(client).datastream_info(10)
    assert info.sampling_step == timedelta(minutes=10)
    assert info.constraint_count == 2


def test_datastream_info_constraints_as_json_string_and_no_frequency():
    client = FakeClient(
        datastream=datastream({"constraints": '[{"type": "flagRange"}]'})
    )
    info = Source(client).datastream_info(10)
    assert info.sampling_step is None and info.constraint_count == 1


def test_datastream_info_invalid_frequency():
    client = FakeClient(datastream=datastream({"samplingFrequency": "P1M"}))
    with pytest.raises(SourceError):
        Source(client).datastream_info(10)


def test_an_empty_period_needs_one_request():
    client = FakeClient([])
    assert (
        Source(client).observations(
            10,
            datetime(2026, 11, 25, 10, tzinfo=CET),
            datetime(2026, 11, 25, 11, tzinfo=CET),
        )
        == []
    )
    assert len(client.calls) == 1


def test_datastream_info_reads_virtual_definition():
    definition = {
        "sources": [{"alias": "T", "datastreamId": 11}],
        "expressions": [{"expression": "T"}],
    }
    source = Source(
        FakeClient(datastream=datastream({"samplingFrequency": "PT1M", "virtual": definition}))
    )
    info = source.datastream_info(10)
    assert info.virtual_definition == definition
    assert info.sampling_step == timedelta(minutes=1)

import re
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

    def iter_list(self, entity, **query):
        """Apply the start bound and the time/ID pagination cursor."""
        assert entity is ApiObservation
        self.calls.append(query)
        items = sorted(
            self.observations,
            key=lambda item: (instant_of(item.phenomenon_time), item.iot_id),
        )
        bounds = re.findall(
            r"phenomenonTime ge (\S+)", query.get("filter") or ""
        )
        if bounds:
            lowest = max(
                datetime.fromisoformat(bound.replace("Z", "+00:00"))
                for bound in bounds
            )
            items = [
                item
                for item in items
                if instant_of(item.phenomenon_time) >= lowest
            ]
        cursor = re.search(
            r"phenomenonTime gt (\S+) or \(phenomenonTime ge \S+ and @iot.id gt (\d+)\)",
            query.get("filter") or "",
        )
        if cursor:
            time = datetime.fromisoformat(cursor[1])
            key = (time, int(cursor[2]))
            items = [
                item
                for item in items
                if (instant_of(item.phenomenon_time), item.iot_id) > key
            ]
        if query.get("orderby") == "phenomenonTime desc":
            items = list(reversed(items))
        yield from items


def api_observation(iot_id, time, result=1.0, quality="15"):
    return ApiObservation.deserialize(
        {
            "@iot.id": iot_id,
            "phenomenonTime": time,
            "result": result,
            "resultQuality": quality,
        }
    )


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
        "filter": "Datastream/@iot.id eq 10 and phenomenonTime ge 2026-11-25T09:00:00Z "
        "and phenomenonTime le 2026-11-25T10:00:00Z",
        "select": "@iot.id,phenomenonTime,result,resultQuality",
        "orderby": "phenomenonTime asc,id asc",
        "top": 500,
    }
    observation = result[0]
    assert observation.phenomenon_time == datetime(
        2026, 11, 25, 10, 10, tzinfo=CET
    )
    assert (observation.result, observation.result_quality) == (2.5, "15")


def test_single_observation_pages_advance_between_distinct_times():
    client = FakeClient(
        [
            api_observation(1, "2026-11-25T10:10:00+01:00"),
            api_observation(2, "2026-11-25T10:20:00+01:00"),
        ]
    )
    result = Source(client, page_size=1).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert len(result) == 2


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
    assert client.calls[0]["filter"] == (
        "Datastream/@iot.id eq 7 and lower(systemTimeValidity) gt 2026-11-25T09:00:00Z "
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


def test_last_observation_time_until():
    client = FakeClient()
    assert (
        Source(client).last_observation_time(
            3, until=datetime(2026, 11, 25, 12, tzinfo=CET)
        )
        is None
    )
    assert (
        client.calls[0]["filter"]
        == "Datastream/@iot.id eq 3 and phenomenonTime le 2026-11-25T11:00:00Z"
    )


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


def test_pages_follow_phenomenon_time_not_next_link():
    observations = [
        api_observation(k, f"2026-11-25T10:{k:02d}:00+01:00")
        for k in range(10)
    ]
    # two observations share 10:04
    observations.append(api_observation(99, "2026-11-25T10:04:00+01:00"))
    client = FakeClient(observations)
    result = Source(client, page_size=3).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert len(result) == 11
    assert [o.phenomenon_time for o in result] == sorted(
        o.phenomenon_time for o in result
    )
    assert (
        "phenomenonTime ge 2026-11-25T09:02:00Z and @iot.id gt 2"
        in client.calls[1]["filter"]
    )
    assert all(call["top"] == 3 for call in client.calls)


def test_a_page_never_reads_past_page_size():
    client = FakeClient(
        [
            api_observation(k, f"2026-11-25T10:{k:02d}:00+01:00")
            for k in range(10)
        ]
    )
    page = Source(client, page_size=4).read_page("Datastream/@iot.id eq 10")
    assert len(page) == 4


def test_observations_at_one_time_can_span_multiple_pages():
    client = FakeClient(
        [
            api_observation(k, "2026-11-25T10:05:00+01:00", result=k)
            for k in reversed(range(5))
        ]
    )
    result = Source(client, page_size=2).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert [observation.result for observation in result] == list(range(5))


class CappedClient(FakeClient):
    """Server that returns at most cap observations whatever $top asks."""

    def __init__(self, observations, cap):
        super().__init__(observations)
        self.cap = cap

    def iter_list(self, entity, **query):
        for count, item in enumerate(super().iter_list(entity, **query)):
            if count == self.cap:
                return
            yield item


def test_a_server_cap_on_top_loses_no_data():
    observations = [
        api_observation(k, f"2026-11-25T10:{k:02d}:00+01:00")
        for k in range(25)
    ]
    result = Source(
        CappedClient(observations, cap=4), page_size=10
    ).observations(
        10,
        datetime(2026, 11, 25, 10, tzinfo=CET),
        datetime(2026, 11, 25, 11, tzinfo=CET),
    )
    assert len(result) == 25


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

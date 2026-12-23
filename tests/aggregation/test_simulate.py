"""Tests for the data simulator (fake client, nothing written)."""

import random
from argparse import Namespace
from datetime import datetime, timedelta, timezone

from istsos4_client.models import Datastream
from istsos4_client.models import Observation as ApiObservation
from service.simulate import (
    Simulator,
    SimulatorError,
    api_quality,
    next_value,
    random_tips,
    sampled_times,
)

CET = timezone(timedelta(hours=1))
TEN = timedelta(minutes=10)


def at(hour, minute, second=0):
    return datetime(2026, 11, 30, hour, minute, second, tzinfo=CET)


def test_sampled_times_first_tick_writes_one_slot():
    assert sampled_times(None, at(10, 20), TEN) == [at(10, 20)]
    assert sampled_times(None, at(10, 27), TEN) == [at(10, 20)]


def test_sampled_times_cover_the_slots_since_the_previous_tick():
    assert sampled_times(at(10, 20), at(10, 30), TEN) == [at(10, 30)]
    assert sampled_times(at(10, 20), at(10, 30), timedelta(minutes=5)) == [
        at(10, 25),
        at(10, 30),
    ]
    assert sampled_times(at(10, 0), at(10, 30), TEN) == [
        at(10, 10),
        at(10, 20),
        at(10, 30),
    ]  # a failed tick is retried


def test_random_tips_are_inside_the_tick_and_ordered():
    rng = random.Random(1)
    for attempt in range(200):
        tips = random_tips(rng, at(10, 30), 10, 0.5, 5)
        assert len(tips) <= 5
        assert tips == sorted(tips)
        assert all(at(10, 20) < tip <= at(10, 30) for tip in tips)
        assert len(set(tips)) == len(tips)


def test_random_tips_probability_bounds():
    rng = random.Random(2)
    assert all(
        random_tips(rng, at(10, 30), 10, 0.0, 5) == [] for attempt in range(50)
    )
    assert all(
        random_tips(rng, at(10, 30), 10, 1.0, 5) for attempt in range(50)
    )


def test_next_value_stays_within_the_noise():
    rng = random.Random(3)
    for attempt in range(100):
        assert abs(next_value(rng, 10.0, 0.5) - 10.0) <= 0.5 + 1e-9


class FakeClient:
    """Last observations, a samplingFrequency, and the posted observations."""

    def __init__(self):
        self.posted = []

    def iter(self, entity, *, parent, **query):
        assert entity is ApiObservation
        datastream_id = int(parent.removeprefix("Datastreams(").removesuffix(")"))
        value = 12.5 if datastream_id == 7 else 0.2
        yield ApiObservation.deserialize(
            {
                "@iot.id": 1,
                "phenomenonTime": "2026-11-25T10:00:00+01:00",
                "result": value,
                "resultQuality": 100,
            }
        )

    def get(self, entity, entity_id, **options):
        assert entity is Datastream
        return Datastream.deserialize(
            {
                "@iot.id": entity_id,
                "name": "ds",
                "description": "ds",
                "observationType": "x",
                "unitOfMeasurement": {
                    "name": "c",
                    "symbol": "c",
                    "definition": "c",
                },
                "properties": {"samplingFrequency": "PT10M"},
            }
        )

    def post(self, observation, commit_message=None):
        assert commit_message
        self.posted.append(observation)
        return ApiObservation(iot_id=1000 + len(self.posted))


def args(**overrides):
    values = dict(
        sampled=7,
        event=17,
        every=10,
        noise=0.5,
        event_probability=1.0,
        max_tips=3,
        tip_value=None,
        seed=None,
        once=False,
    )
    values.update(overrides)
    return Namespace(**values)


def test_tick_writes_sampled_and_event_observations(capsys):
    client = FakeClient()
    simulator = Simulator(client, args(), random.Random(4))
    simulator.tick(at(10, 30))
    sampled = [o for o in client.posted if o.datastream == 7]
    events = [o for o in client.posted if o.datastream == 17]
    assert [o.phenomenon_time for o in sampled] == [at(10, 30)]
    assert abs(sampled[0].result - 12.5) <= 0.5
    assert sampled[0].result_quality == "100"
    assert "FeatureOfInterest" not in sampled[0].serialize()
    assert 1 <= len(events) <= 3 and all(o.result == 0.2 for o in events)
    simulator.tick(at(10, 40))
    assert [o.phenomenon_time for o in client.posted if o.datastream == 7] == [
        at(10, 30),
        at(10, 40),
    ]
    assert "sampled ds 7" in capsys.readouterr().out


def test_slots_already_stored_are_not_written_again():
    client = FakeClient()
    simulator = Simulator(client, args(event=None), random.Random(5))
    simulator.sampled.last_time = at(10, 20)
    simulator.tick(at(10, 27))
    assert client.posted == []
    simulator.tick(at(10, 30))
    assert [o.phenomenon_time for o in client.posted] == [at(10, 30)]


def test_a_refused_write_reports_the_payload():
    class RefusingClient(FakeClient):
        def post(self, observation, commit_message=None):
            raise RuntimeError("400 Invalid entity")

    simulator = Simulator(
        RefusingClient(), args(sampled=None), random.Random(6)
    )
    try:
        simulator.tick(at(10, 30))
    except SimulatorError as error:
        assert "400 Invalid entity" in str(error) and '"Datastream"' in str(
            error
        )
    else:
        raise AssertionError("expected SimulatorError")


def test_api_quality_is_json_text():
    assert api_quality(None) is None
    assert api_quality(100) == "100"
    assert api_quality("100") == "100"
    assert api_quality({"qc": 3}) == '{"qc": 3}'

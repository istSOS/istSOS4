import pytest

from app.sta2rest import sta2rest


@pytest.fixture(autouse=True)
def enable_versioning(monkeypatch):
    monkeypatch.setattr(sta2rest, "VERSIONING", True)


def test_as_of_preserves_fractional_seconds():
    out = sta2rest.STA2REST.convert_query(
        "/istsos4/v1.1/Things?$as_of=2020-01-02T03:04:05.123456Z"
    )
    assert out["as_of_value"] == "2020-01-02T03:04:05.123456Z"
    assert "2020-01-02 03:04:05.123456+00:00" in out["main_query"]
    assert "?$as_of=2020-01-02T03:04:05.123456Z" in out["main_query"]


def test_as_of_normalizes_timezone_with_fractional_seconds():
    out = sta2rest.STA2REST.convert_query(
        "/istsos4/v1.1/Things?$as_of=2020-01-02T05:04:05.123456+02:00"
    )
    assert out["as_of_value"] == "2020-01-02T03:04:05.123456Z"
    assert "2020-01-02 03:04:05.123456+00:00" in out["main_query"]


def test_as_of_keeps_whole_seconds_without_trailing_zeros():
    out = sta2rest.STA2REST.convert_query(
        "/istsos4/v1.1/Things?$as_of=2020-01-02T03:04:05Z"
    )
    assert out["as_of_value"] == "2020-01-02T03:04:05Z"
    assert "2020-01-02 03:04:05+00:00" in out["main_query"]


def test_from_to_preserves_fractional_seconds_in_same_second():
    out = sta2rest.STA2REST.convert_query(
        "/istsos4/v1.1/Things?$from_to=2020-01-02T03:04:05.123456Z/2020-01-02T03:04:05.654321Z"
    )
    assert "timestamptz('2020-01-02 03:04:05.123456+00:00')" in out["main_query"]
    assert "timestamptz('2020-01-02 03:04:05.654321+00:00')" in out["main_query"]

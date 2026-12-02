"""Tests for the environment helpers."""

from datetime import timedelta

import pytest
from service import settings


@pytest.mark.parametrize(
    "text, expected",
    [
        ("true", True),
        ("TRUE", True),
        ("1", True),
        ("yes", True),
        (" on ", True),
        ("false", False),
        ("0", False),
        ("no", False),
        ("off", False),
        ("", False),
    ],
)
def test_env_flag(monkeypatch, text, expected):
    monkeypatch.setenv("AGGREGATION_RUN_ON_STARTUP", text)
    assert settings.env_flag("AGGREGATION_RUN_ON_STARTUP") is expected


def test_env_flag_default_and_invalid(monkeypatch):
    monkeypatch.delenv("AGGREGATION_RUN_ON_STARTUP", raising=False)
    assert settings.env_flag("AGGREGATION_RUN_ON_STARTUP") is False
    assert (
        settings.env_flag("AGGREGATION_RUN_ON_STARTUP", default=True) is True
    )
    monkeypatch.setenv("AGGREGATION_RUN_ON_STARTUP", "maybe")
    with pytest.raises(SystemExit):
        settings.env_flag("AGGREGATION_RUN_ON_STARTUP")


def test_env_int(monkeypatch):
    monkeypatch.delenv("AGGREGATION_AT_MINUTE", raising=False)
    assert settings.env_int("AGGREGATION_AT_MINUTE", 3) == 3
    monkeypatch.setenv("AGGREGATION_AT_MINUTE", "7")
    assert settings.env_int("AGGREGATION_AT_MINUTE", 3) == 7
    monkeypatch.setenv("AGGREGATION_AT_MINUTE", "seven")
    with pytest.raises(SystemExit):
        settings.env_int("AGGREGATION_AT_MINUTE", 3)


def test_required_value(monkeypatch):
    monkeypatch.delenv("AGGREGATION_DB_DSN", raising=False)
    with pytest.raises(SystemExit):
        settings.database_dsn()
    assert settings.env_value("AGGREGATION_DB_DSN", required=False) is None


class RecordingClient:
    """Stands in for istsos4_client.Client and records its arguments."""

    def __init__(self, base_url, username=None, password=None):
        self.base_url, self.username, self.password = (
            base_url,
            username,
            password,
        )


def test_client_logs_in_only_when_auth_is_on(monkeypatch):
    monkeypatch.setattr(settings, "Client", RecordingClient)
    monkeypatch.setenv("AGGREGATION_API_URL", "http://api:5000/istsos4/v1.1")
    monkeypatch.setenv("AGGREGATION_API_USERNAME", "admin")
    monkeypatch.setenv("AGGREGATION_API_PASSWORD", "secret")
    monkeypatch.delenv("AGGREGATION_API_AUTH", raising=False)
    assert (
        settings.make_client().username == "admin"
    )  # default: on when a username is set
    monkeypatch.setenv("AGGREGATION_API_AUTH", "0")
    assert settings.make_client().username is None
    monkeypatch.delenv("AGGREGATION_API_USERNAME")
    monkeypatch.setenv("AGGREGATION_API_AUTH", "1")
    with pytest.raises(SystemExit):
        settings.make_client()


def test_change_detection_defaults(monkeypatch):
    for name in (
        "VERSIONING",
        "AGGREGATION_LOOKBACK",
        "AGGREGATION_DAILY_LOOKBACK",
    ):
        monkeypatch.delenv(name, raising=False)
    changes = settings.change_detection()
    assert changes.versioning is False
    assert changes.lookback == timedelta(hours=6)
    assert changes.daily_lookback == timedelta(days=7)
    assert "no versioning" in settings.describe_changes(changes)


def test_change_detection_from_the_environment(monkeypatch):
    monkeypatch.setenv("VERSIONING", "1")
    monkeypatch.setenv("AGGREGATION_LOOKBACK", "PT12H")
    monkeypatch.setenv("AGGREGATION_DAILY_LOOKBACK", "P14D")
    changes = settings.change_detection()
    assert changes.versioning is True
    assert changes.lookback == timedelta(hours=12)
    assert changes.daily_lookback == timedelta(days=14)
    assert "systemTimeValidity" in settings.describe_changes(changes)


@pytest.mark.parametrize(
    "name, value",
    [
        ("AGGREGATION_LOOKBACK", "six hours"),
        ("AGGREGATION_LOOKBACK", "P1M"),
        ("AGGREGATION_DAILY_LOOKBACK", "PT1H"),  # shorter than PT6H
        ("VERSIONING", "maybe"),
    ],
)
def test_change_detection_invalid(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit):
        settings.change_detection()
